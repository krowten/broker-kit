"""Shipping over NATS JetStream: consumes order.placed, publishes shipment.created.

Plain nats-py. Nothing here comes from broker-kit: the subjects, the stream and the consumer name
come from the AsyncAPI document the broker-kit service generates, the message format (the
CloudEvents NATS binding, binary mode) is the documented one.
The `# region` markers are the fragments the documentation shows; the rest is what the interop
stand needs to see what went over the wire.
"""

import asyncio
import os

NATS_URL = os.environ.get("NATS_URL", "nats://localhost:4222")
OUT = os.environ.get("OUT", "/out/shipping-nats.jsonl")
ASYNCAPI = os.environ.get("ASYNCAPI", "/contract/nats.json")

# region nats-py-names
import json

import nats
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

SOURCE = "shipping"
GROUP = "shipping"

# The AsyncAPI document the broker-kit service writes with generateAsyncApi({ driver }). A channel's
# address is the topic's subject; x-nats-stream and x-nats-consumer name the stream and the group.
with open(ASYNCAPI) as f:
    asyncapi = json.load(f)


def subject_of(topic: str) -> str:
    return asyncapi["channels"][topic]["address"]


def stream_of(topic: str) -> str:
    return asyncapi["channels"][topic]["x-nats-stream"]


def consumer_of(topic: str, group: str) -> dict:
    return asyncapi["operations"][f"{topic}.{group}.receive"]["x-nats-consumer"]
# endregion


# region nats-py-cloudevent
import uuid
from datetime import datetime, timezone
from urllib.parse import quote, unquote


# The CloudEvents NATS binding, binary mode: every attribute is a header ce-<attribute>, the body
# is the JSON bytes, the content type is ce-datacontenttype. The binding percent-encodes the values:
# space, the double quote, % and everything outside printable ASCII (UTF-8 bytes as %XX).
def encode(value: str) -> str:
    printable = "".join(chr(c) for c in range(0x21, 0x7F) if chr(c) not in '"%')
    return quote(value, safe=printable)


def cloudevent(event_type: str, payload: dict, source: str, subject: str | None = None):
    headers = {
        "ce-specversion": "1.0",
        "ce-id": str(uuid.uuid4()),
        "ce-source": source,
        "ce-type": event_type,
        "ce-time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "ce-datacontenttype": "application/json",
    }
    if subject is not None:
        headers["ce-subject"] = subject
    headers = {name: encode(value) for name, value in headers.items()}
    return headers, json.dumps(payload).encode("utf-8")
# endregion


def record(direction: str, headers: dict, body: bytes):
    """What the stand checks: every message this service received or sent, as it was on the wire."""
    with open(OUT, "a") as out:
        out.write(json.dumps({"direction": direction, "headers": headers, "body": body.decode()}) + "\n")


async def main():
    nc = await nats.connect(NATS_URL)
    js = nc.jetstream()

    # region nats-py-consumer
    # A durable pull consumer for the group on the topic's stream, configured like broker-kit's
    # own: explicit acks, unlimited redeliveries, only messages published from now on.
    consumer = consumer_of("order.placed", GROUP)
    await js.add_consumer(
        stream_of("order.placed"),
        ConsumerConfig(
            durable_name=consumer["name"],
            filter_subjects=consumer["filterSubjects"],
            ack_policy=AckPolicy.EXPLICIT,
            deliver_policy=DeliverPolicy.NEW,
            max_deliver=-1,
        ),
    )
    orders = await js.pull_subscribe_bind(consumer["name"], stream_of("order.placed"))
    # endregion

    # region nats-py-handler
    async def on_message(msg):
        headers = dict(msg.headers or {})
        if headers.get("ce-specversion") != "1.0" or headers.get("ce-type") != "order.placed":
            print(f"dropping a message that is not an order.placed CloudEvent: {headers}")
            await msg.term()
            return
        if headers.get("ce-datacontenttype") != "application/json":
            print(f"dropping a message without a JSON content type: {headers}")
            await msg.term()
            return
        order = json.loads(msg.data)
        print(f"order {order['orderId']} from {headers['ce-source']} (id {headers['ce-id']})")

        out_headers, out_body = cloudevent(
            "shipment.created",
            {"orderId": order["orderId"], "carrier": "PostEx", "trackingNumber": f"PX{uuid.uuid4().hex[:8].upper()}"},
            source=SOURCE,
            subject=unquote(headers["ce-subject"]) if "ce-subject" in headers else None,
        )
        # Keep the trace going: the reply carries the trace context of the order.
        if "traceparent" in headers:
            out_headers["traceparent"] = headers["traceparent"]
        # Publish first, acknowledge after. Nats-Msg-Id makes the stream drop a retried publish.
        await js.publish(subject_of("shipment.created"), out_body, headers={**out_headers, "Nats-Msg-Id": out_headers["ce-id"]})
        print(f"shipment.created sent for {order['orderId']} (id {out_headers['ce-id']})")
        await msg.ack()
    # endregion

    # The stand records both directions without touching the handler above.
    handle = on_message
    publish = js.publish

    async def on_message(msg):
        record("received", dict(msg.headers or {}), msg.data)
        await handle(msg)

    async def recording_publish(subject, payload, headers=None, **kwargs):
        record("sent", {k: v for k, v in (headers or {}).items() if k != "Nats-Msg-Id"}, payload)
        return await publish(subject, payload, headers=headers, **kwargs)

    js.publish = recording_publish

    # region nats-py-consume
    print(f"shipping (NATS) is waiting for orders on {subject_of('order.placed')}")
    while True:
        try:
            messages = await orders.fetch(10, timeout=5)
        except nats.errors.TimeoutError:
            continue
        for msg in messages:
            await on_message(msg)
    # endregion


if __name__ == "__main__":
    asyncio.run(main())
