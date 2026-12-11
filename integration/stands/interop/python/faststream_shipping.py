"""Shipping on FastStream: consumes order.placed and publishes shipment.created over RabbitMQ, NATS
JetStream and Redis Streams, one FastStream broker each, in one process.

Nothing here comes from broker-kit: the names come from the AsyncAPI documents the broker-kit side
generates (one per broker, for drivers with the key prefix `fs`). On RabbitMQ and NATS, FastStream
reads and writes headers and body as they are, so it only has to set the CloudEvents attributes;
on Redis the broker-kit side reads and writes FastStream's own layout through the driver's
entryFormat (the FastStream recipe). The `# region` markers are the fragments the documentation
shows.
"""

import asyncio
import json
import os
import uuid
from datetime import datetime, timezone
from urllib.parse import quote, unquote

from nats.js.api import DeliverPolicy

from faststream import AckPolicy, BaseMiddleware, FastStream
from faststream.nats import JStream, NatsBroker, NatsMessage, PullSub
from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitMessage, RabbitQueue
from faststream.redis import RedisBroker, RedisStreamMessage, StreamSub

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://broker_kit:broker_kit@localhost:5672/")
NATS_URL = os.environ.get("NATS_URL", "nats://localhost:4222")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")
GROUP = "shipping"


def document(broker: str) -> dict:
    with open(f"/contract/{broker}-faststream.json") as f:
        return json.load(f)


def shipment(order: dict) -> dict:
    return {"orderId": order["orderId"], "carrier": "PostEx", "trackingNumber": f"PX{uuid.uuid4().hex[:8].upper()}"}


# region faststream-attributes
# The CloudEvents attributes of a reply, with the order's subject carried over. FastStream sets the
# content type itself: application/json for a dict.
def attributes(event_type: str, order: dict) -> dict:
    reply = {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": "shipping",
        "type": event_type,
        "time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    if "subject" in order:
        reply["subject"] = order["subject"]
    return reply


# The order's trace context goes on as the header traceparent, on every broker.
def trace(headers: dict) -> dict:
    return {"traceparent": headers["traceparent"]} if "traceparent" in headers else {}
# endregion


# region faststream-rabbitmq
rabbitmq = document("rabbitmq")
rabbit = RabbitBroker(RABBITMQ_URL)


def exchange(topic: str) -> RabbitExchange:
    # broker-kit declares a fanout exchange per topic; FastStream only uses it.
    name = rabbitmq["channels"][topic]["bindings"]["amqp"]["exchange"]["name"]
    return RabbitExchange(name, type=ExchangeType.FANOUT, durable=True, declare=False)


# The group's queue, declared like broker-kit's own: a durable quorum queue bound to the exchange.
queue = RabbitQueue(
    rabbitmq["operations"][f"order.placed.{GROUP}.receive"]["x-amqp-queue"]["name"],
    durable=True,
    arguments={"x-queue-type": "quorum", "x-delivery-limit": -1},
)


# On an error, put the message back (nack with requeue) instead of dropping it, FastStream's default.
@rabbit.subscriber(queue, exchange("order.placed"), ack_policy=AckPolicy.NACK_ON_ERROR)
async def on_rabbitmq_order(order: dict, msg: RabbitMessage):
    # The CloudEvents AMQP binding: attribute x is the header cloudEvents_x.
    ce = {k.removeprefix("cloudEvents_"): v for k, v in msg.headers.items() if k.startswith("cloudEvents_")}
    if ce.get("type") != "order.placed":
        return
    reply = attributes("shipment.created", ce)
    await rabbit.publish(
        shipment(order),
        exchange=exchange("shipment.created"),
        headers={**{f"cloudEvents_{k}": v for k, v in reply.items()}, **trace(msg.headers)},
        message_id=reply["id"],  # broker-kit takes the message id from here
    )
# endregion


# region faststream-nats
nats_doc = document("nats")
nats = NatsBroker(NATS_URL)
consumer = nats_doc["operations"][f"order.placed.{GROUP}.receive"]["x-nats-consumer"]


# The CloudEvents NATS binding: attribute x is the header ce-x, its value percent-encoded (space, ",
# % and everything outside printable ASCII).
def encode(value: str) -> str:
    return quote(value, safe="".join(chr(c) for c in range(0x21, 0x7F) if chr(c) not in '"%'))


# A durable pull consumer of the group on broker-kit's stream, like broker-kit's own: from new
# messages on, not the whole stream. On an error, nak the message for redelivery instead of
# terminating it, FastStream's default.
@nats.subscriber(
    consumer["filterSubjects"][0],
    stream=JStream(nats_doc["channels"]["order.placed"]["x-nats-stream"], declare=False),
    durable=consumer["name"],
    pull_sub=PullSub(),
    deliver_policy=DeliverPolicy.NEW,
    ack_policy=AckPolicy.NACK_ON_ERROR,
)
async def on_nats_order(order: dict, msg: NatsMessage):
    ce = {k.removeprefix("ce-"): unquote(v) for k, v in msg.headers.items() if k.startswith("ce-")}
    if ce.get("type") != "order.placed":
        return
    reply = attributes("shipment.created", ce)
    channel = nats_doc["channels"]["shipment.created"]
    await nats.publish(
        shipment(order),
        channel["address"],
        # The binding's name for the content type; FastStream also sets content-type, which
        # broker-kit reads only when the attribute is missing.
        headers={
            **{f"ce-{k}": encode(v) for k, v in reply.items()},
            "ce-datacontenttype": "application/json",
            **trace(msg.headers),
        },
        stream=channel["x-nats-stream"],
    )
# endregion


# region faststream-shipping
redis_doc = document("redis")
redis = RedisBroker(REDIS_URL)
orders = redis_doc["channels"]["order.placed"]["address"]
group = redis_doc["operations"][f"order.placed.{GROUP}.receive"]["x-redis-group"]["name"]


# An entry whose handler failed stays pending; claim_min_idle_time (XREADGROUP ... CLAIM, Redis 8.4+)
# reads it again once it has been pending that long. Without it, it is never delivered again. It is
# also the lease: an entry still being handled after 5 s is claimed by the next read, so set it
# above your slowest handler.
@redis.subscriber(stream=StreamSub(orders, group=group, consumer="shipping-1", claim_min_idle_time=5_000))
async def on_redis_order(order: dict, msg: RedisStreamMessage):
    # broker-kit's entryFormat puts the headers as they are: ce-*, content-type, traceparent.
    ce = {k.removeprefix("ce-"): v for k, v in msg.headers.items() if k.startswith("ce-")}
    if ce.get("type") != "order.placed":
        return
    reply = attributes("shipment.created", ce)
    await redis.publish(
        shipment(order),
        stream=redis_doc["channels"]["shipment.created"]["address"],
        headers={**{f"ce-{k}": v for k, v in reply.items()}, **trace(msg.headers)},
    )
# endregion


class FailFirst(BaseMiddleware):
    """Fails the first delivery of every message once, so that the stand sees FastStream take a
    redelivered message on every broker: the reply only comes if the message came back."""

    seen: set = set()

    async def consume_scope(self, call_next, msg):
        key = (type(msg).__name__, msg.body)
        if key not in FailFirst.seen:
            FailFirst.seen.add(key)
            raise RuntimeError("the stand fails the first delivery of every message")
        return await call_next(msg)


for broker in (rabbit, nats, redis):
    broker.add_middleware(FailFirst)

app = FastStream(rabbit)


@app.after_startup
async def start_others():
    await nats.start()
    await redis.start()
    print("shipping (FastStream) is waiting for orders on RabbitMQ, NATS and Redis")


@app.on_shutdown
async def stop_others():
    await nats.stop()
    await redis.stop()


if __name__ == "__main__":
    asyncio.run(app.run())
