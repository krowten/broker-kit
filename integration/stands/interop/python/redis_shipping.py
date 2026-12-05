"""Shipping over Redis Streams: consumes order.placed, publishes shipment.created.

Plain redis-py. Nothing here comes from broker-kit: the stream keys and the group come from the
AsyncAPI document the broker-kit service generates, the entry layout is the one the Redis driver
page documents (there is no CloudEvents binding for Redis). The `# region` markers are the
fragments the documentation shows; the rest is what the interop stand needs to see what went over
the wire.
"""

import os

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")
OUT = os.environ.get("OUT", "/out/shipping-redis.jsonl")
ASYNCAPI = os.environ.get("ASYNCAPI", "/contract/redis.json")

# region redis-py-names
import json

import redis

SOURCE = "shipping"
GROUP = "shipping"

# The AsyncAPI document the broker-kit service writes with generateAsyncApi({ driver }). A channel's
# address is the key of the topic's stream; x-redis-group names the group's consumer group.
with open(ASYNCAPI) as f:
    asyncapi = json.load(f)


def stream_of(topic: str) -> str:
    return asyncapi["channels"][topic]["address"]


def group_of(topic: str, group: str) -> str:
    return asyncapi["operations"][f"{topic}.{group}.receive"]["x-redis-group"]["name"]
# endregion


# region redis-py-cloudevent
import uuid
from datetime import datetime, timezone


# A broker-kit entry has three fields: id (the message id), headers (a JSON object: the CloudEvents
# attributes as ce-*, content-type, traceparent) and body (the JSON body).
def cloudevent(event_type: str, payload: dict, source: str, subject: str | None = None):
    headers = {
        "ce-specversion": "1.0",
        "ce-id": str(uuid.uuid4()),
        "ce-source": source,
        "ce-type": event_type,
        "ce-time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "content-type": "application/json",
    }
    if subject is not None:
        headers["ce-subject"] = subject
    return headers, json.dumps(payload).encode("utf-8")


def entry(headers: dict, body: bytes) -> dict:
    return {"id": headers["ce-id"], "headers": json.dumps(headers), "body": body}
# endregion


def record(direction: str, headers: dict, body: bytes):
    """What the stand checks: every message this service received or sent, as it was in Redis."""
    with open(OUT, "a") as out:
        out.write(json.dumps({"direction": direction, "headers": headers, "body": body.decode()}) + "\n")


def main():
    r = redis.Redis.from_url(REDIS_URL)

    # region redis-py-group
    # A consumer group of its own on the topic's stream, reading from new entries on ($), like
    # broker-kit's groups.
    stream, group = stream_of("order.placed"), group_of("order.placed", GROUP)
    try:
        r.xgroup_create(stream, group, id="$", mkstream=True)
    except redis.ResponseError as error:
        if not str(error).startswith("BUSYGROUP"):
            raise
    # endregion

    # region redis-py-handler
    def on_entry(entry_id: bytes, fields: dict):
        headers = json.loads(fields[b"headers"])
        if headers.get("ce-specversion") == "1.0" and headers.get("ce-type") == "order.placed":
            order = json.loads(fields[b"body"])
            print(f"order {order['orderId']} from {headers['ce-source']} (id {headers['ce-id']})")
            out_headers, out_body = cloudevent(
                "shipment.created",
                {"orderId": order["orderId"], "carrier": "PostEx", "trackingNumber": f"PX{uuid.uuid4().hex[:8].upper()}"},
                source=SOURCE,
                subject=headers.get("ce-subject"),
            )
            # Keep the trace going: the reply carries the trace context of the order.
            if "traceparent" in headers:
                out_headers["traceparent"] = headers["traceparent"]
            r.xadd(stream_of("shipment.created"), entry(out_headers, out_body))
            print(f"shipment.created sent for {order['orderId']} (id {out_headers['ce-id']})")
        else:
            print(f"dropping an entry that is not an order.placed CloudEvent: {headers}")
        # Acknowledge, and delete the entry once every group of the stream has (Redis 8.2+), as
        # broker-kit does: a plain XACK would leave it in the stream for good.
        r.execute_command("XACKDEL", stream, group, "ACKED", "IDS", 1, entry_id)
    # endregion

    # The stand records both directions without touching the handler above.
    handle = on_entry
    xadd = r.xadd

    def on_entry(entry_id, fields):
        record("received", json.loads(fields[b"headers"]), fields[b"body"])
        handle(entry_id, fields)

    def recording_xadd(name, fields, *args, **kwargs):
        record("sent", json.loads(fields["headers"]), fields["body"])
        return xadd(name, fields, *args, **kwargs)

    r.xadd = recording_xadd

    # region redis-py-consume
    print(f"shipping (Redis) is waiting for orders on {stream}")
    while True:
        # Block for less than redis-py's socket timeout (5 s by default), or an idle stream raises.
        for _, entries in r.xreadgroup(group, "shipping-1", {stream: ">"}, count=10, block=2000) or []:
            for entry_id, fields in entries:
                on_entry(entry_id, fields)
    # endregion


if __name__ == "__main__":
    main()
