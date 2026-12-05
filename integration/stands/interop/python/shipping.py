"""Shipping service: consumes order.placed, publishes shipment.created.

Plain pika, AMQP 0-9-1. Nothing here comes from broker-kit: the exchange and queue names come from
the AsyncAPI document the broker-kit service generates, the message format (the CloudEvents AMQP
binding as an AMQP 0-9-1 client sees it) is the documented one. The `# region` markers are the
fragments the documentation shows; the rest is what the interop stand needs to see what went over
the wire.
"""

import os

RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://broker_kit:broker_kit@localhost:5672/%2F")
OUT = os.environ.get("OUT", "/out/python.jsonl")
ASYNCAPI = os.environ.get("ASYNCAPI", "/contract/rabbitmq.json")

# region python-names
import json

import pika

SOURCE = "shipping"
GROUP = "shipping"

# The AsyncAPI document the broker-kit service writes with generateAsyncApi({ driver }).
with open(ASYNCAPI) as f:
    asyncapi = json.load(f)


def exchange_of(topic: str) -> str:
    return asyncapi["channels"][topic]["bindings"]["amqp"]["exchange"]["name"]


def queue_of(topic: str, group: str) -> str:
    return asyncapi["operations"][f"{topic}.{group}.receive"]["x-amqp-queue"]["name"]
# endregion


# region python-cloudevent
import json
import uuid
from datetime import datetime, timezone


# The CloudEvents AMQP binding, binary mode: every attribute is an application property named
# cloudEvents_<attribute>, which RabbitMQ shows an AMQP 0-9-1 client as a header of the same name.
# datacontenttype is the content-type property instead.
def cloudevent(event_type: str, payload: dict, source: str, subject: str | None = None):
    headers = {
        "cloudEvents_specversion": "1.0",
        "cloudEvents_id": str(uuid.uuid4()),
        "cloudEvents_source": source,
        "cloudEvents_type": event_type,
        "cloudEvents_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    if subject is not None:
        headers["cloudEvents_subject"] = subject
    return headers, json.dumps(payload).encode("utf-8")
# endregion


def record(direction: str, properties, body: bytes):
    """What the stand checks: every message this service received or sent, as it was on the wire."""
    with open(OUT, "a") as out:
        out.write(json.dumps({
            "direction": direction,
            "headers": {k: v.decode() if isinstance(v, bytes) else v for k, v in (properties.headers or {}).items()},
            "content_type": properties.content_type,
            "message_id": properties.message_id,
            "body": body.decode(),
        }) + "\n")


def main():
    connection = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
    channel = connection.channel()

    # region python-topology
    # Topology, as broker-kit declares it: a durable fanout exchange per topic and a durable
    # quorum queue per group, bound to it. x-delivery-limit -1 keeps RabbitMQ from dropping
    # a message after 20 failed deliveries. broker-kit also gives each of its own groups a
    # consumer timeout and a dead-letter exchange; this service keeps neither.
    for topic in ("order.placed", "shipment.created"):
        channel.exchange_declare(exchange_of(topic), exchange_type="fanout", durable=True)
    queue = queue_of("order.placed", GROUP)
    channel.queue_declare(
        queue,
        durable=True,
        arguments={"x-queue-type": "quorum", "x-delivery-limit": -1},
    )
    channel.queue_bind(queue, exchange_of("order.placed"))
    channel.confirm_delivery()
    # endregion

    # region python-handler
    def on_message(ch, method, properties, body):
        headers = {k: v.decode() if isinstance(v, bytes) else v for k, v in (properties.headers or {}).items()}
        if headers.get("cloudEvents_specversion") != "1.0" or headers.get("cloudEvents_type") != "order.placed":
            print(f"dropping a message that is not an order.placed CloudEvent: {headers}")
            ch.basic_nack(method.delivery_tag, requeue=False)
            return
        order = json.loads(body)
        print(f"order {order['orderId']} from {headers['cloudEvents_source']} (id {headers['cloudEvents_id']})")

        out_headers, out_body = cloudevent(
            "shipment.created",
            {
                "orderId": order["orderId"],
                "carrier": "PostEx",
                "trackingNumber": f"PX{uuid.uuid4().hex[:8].upper()}",
            },
            source=SOURCE,
            subject=headers.get("cloudEvents_subject"),
        )
        # Keep the trace going: the reply carries the trace context of the order.
        if "traceparent" in headers:
            out_headers["traceparent"] = headers["traceparent"]
        # Publish first, acknowledge after: a crash in between gives a duplicate, never a loss.
        ch.basic_publish(
            exchange_of("shipment.created"),
            "",
            out_body,
            pika.BasicProperties(
                delivery_mode=2,  # persistent
                message_id=out_headers["cloudEvents_id"],
                content_type="application/json",
                headers=out_headers,
            ),
        )
        print(f"shipment.created sent for {order['orderId']} (id {out_headers['cloudEvents_id']})")
        ch.basic_ack(method.delivery_tag)
    # endregion

    # The stand records both directions without touching the handler above.
    handle = on_message
    publish = channel.basic_publish

    def on_message(ch, method, properties, body):
        record("received", properties, body)
        handle(ch, method, properties, body)

    def recording_publish(exchange, routing_key, body, properties):
        record("sent", properties, body)
        publish(exchange, routing_key, body, properties)

    channel.basic_publish = recording_publish

    # region python-consume
    channel.basic_qos(prefetch_count=10)
    channel.basic_consume(queue, on_message)
    print(f"shipping is waiting for orders on {queue}")
    channel.start_consuming()
    # endregion


if __name__ == "__main__":
    main()
