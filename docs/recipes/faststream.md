---
description: Share broker-kit topics with Python services on FastStream - RabbitMQ and NATS as they are, Redis Streams through the driver's entryFormat.
---

# FastStream

[FastStream](https://faststream.ag2.ai) is a Python framework for services on message brokers. A
FastStream service and a broker-kit service can publish and consume the same topics on RabbitMQ,
NATS JetStream and Redis Streams; FastStream has no PostgreSQL broker, where Python sends with
broker-kit's [SQL functions](../guides/other-languages.md#postgresql-sending-with-sql). Checked
with FastStream 0.7.9 in both directions; the table of what works where is in
[Other languages](../guides/other-languages.md#faststream-and-watermill).

The code below is one FastStream process with a broker for each of them. It reads every exchange,
queue, subject, stream and key from the [AsyncAPI document](../guides/asyncapi.md) the broker-kit
side generates, answers each `order.placed` with a `shipment.created`, and sets the CloudEvents
attributes broker-kit needs on the reply:

<!-- snippet: integration/stands/interop/python/faststream_shipping.py#faststream-attributes -->

```py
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
```

## RabbitMQ

FastStream reads AMQP headers and body as they are. The attributes travel as `cloudEvents_<name>`
headers (the CloudEvents AMQP binding), the content type as the AMQP property, which FastStream sets
itself. Pass the `id` attribute as `message_id` too: broker-kit takes the message id from that
property when there is one.

<!-- snippet: integration/stands/interop/python/faststream_shipping.py#faststream-rabbitmq -->

```py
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
```

## NATS JetStream

The attributes travel as `ce-<name>` headers with percent-encoded values (the CloudEvents NATS
binding). FastStream adds a `content-type` header, which broker-kit reads as well as
`ce-datacontenttype`. The subscriber is a durable pull consumer of its group on broker-kit's stream;
`declare=False` leaves the stream to broker-kit.

<!-- snippet: integration/stands/interop/python/faststream_shipping.py#faststream-nats -->

```py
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
```

## Redis Streams

FastStream writes every Redis message as one field `__data__` in a binary layout of its own
(`BinaryMessageFormatV1`), while broker-kit writes the fields `id`, `headers` and `body`. Give the
broker-kit driver an [`entryFormat`](../drivers/redis.md#entry-format) that reads and writes
FastStream's layout:

<!-- snippet: integration/stands/interop/ts/frameworks/faststream.ts#faststream-entry-format -->

```ts
// faststream.ts
import type { Headers } from 'broker-kit';
import type { RedisEntryFormat } from 'broker-kit/redis';

// FastStream 0.7 writes a Redis message as one field `__data__`, in its BinaryMessageFormatV1: an
// 8-byte marker, version 1, the offsets of the headers and of the body, the headers as
// length-prefixed strings, then the body. Numbers are big-endian.
const MARKER = Uint8Array.of(0x89, 0x42, 0x49, 0x4e, 0x0d, 0x0a, 0x1a, 0x0a);
const HEADERS_AT = MARKER.length + 2 + 4 + 4;
const utf8 = new TextEncoder();
const text = new TextDecoder();

export const fastStream: RedisEntryFormat = {
	encode(_topic, { headers, body }) {
		const strings = Object.entries(headers)
			.flat()
			.map((s) => utf8.encode(s));
		// Lengths and the header count are 16-bit: a longer one would wrap around and break the frame.
		const tooLong = strings.find((s) => s.byteLength > 0xffff);
		if (tooLong || strings.length / 2 > 0xffff) {
			throw new RangeError('FastStream frames hold header names and values of at most 64 KiB');
		}
		const bodyAt = HEADERS_AT + 2 + strings.reduce((n, s) => n + 2 + s.byteLength, 0);
		const data = new Uint8Array(bodyAt + body.byteLength);
		const view = new DataView(data.buffer);
		data.set(MARKER);
		view.setUint16(MARKER.length, 1);
		view.setUint32(MARKER.length + 2, HEADERS_AT);
		view.setUint32(MARKER.length + 6, bodyAt);
		view.setUint16(HEADERS_AT, strings.length / 2);
		let at = HEADERS_AT + 2;
		for (const s of strings) {
			view.setUint16(at, s.byteLength);
			data.set(s, at + 2);
			at += 2 + s.byteLength;
		}
		data.set(body, bodyAt);
		return { __data__: data };
	},
	decode(_topic, fields) {
		const data = fields.get('__data__');
		if (!data || data.byteLength < HEADERS_AT || MARKER.some((b, i) => data[i] !== b)) {
			return undefined; // not FastStream's: read it as broker-kit's own
		}
		const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
		if (view.getUint16(MARKER.length) !== 1) return undefined;
		const bodyAt = view.getUint32(MARKER.length + 6);
		let at = view.getUint32(MARKER.length + 2);
		// A cut or broken frame is not FastStream's either: broker-kit dead-letters what neither reads.
		const fits = (length: number) => at + length <= bodyAt && bodyAt <= data.byteLength;
		if (!fits(2)) return undefined;
		const count = view.getUint16(at);
		at += 2;
		const readString = () => {
			if (!fits(2) || !fits(2 + view.getUint16(at))) return undefined;
			const length = view.getUint16(at);
			const value = text.decode(data.subarray(at + 2, at + 2 + length));
			at += 2 + length;
			return value;
		};
		const headers: Headers = {};
		for (let i = 0; i < count; i++) {
			const name = readString();
			const value = readString();
			if (name === undefined || value === undefined) return undefined;
			headers[name] = value;
		}
		const body = data.subarray(bodyAt);
		return { id: headers['ce-id'] ?? '', headers, body };
	}
};
```

Use it in the driver of every broker-kit service that shares these topics. A key prefix of their
own keeps them apart from topics only broker-kit reads:

<!-- snippet: integration/stands/interop/ts/frameworks.ts#faststream-driver -->

```ts
const fastStreamDriver = redis({ client, prefix: 'fs', entryFormat: fastStream });
```

The FastStream subscriber gets broker-kit's headers as they are (`ce-*`, `content-type`,
`traceparent`) and sets `ce-*` on its reply:

<!-- snippet: integration/stands/interop/python/faststream_shipping.py#faststream-shipping -->

```py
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
```

### Things to know

- **The FastStream side sets the CloudEvents attributes** on every broker (`specversion`, `id`,
  `source`, `type`); a message without them is dead-lettered by broker-kit as `invalid-message`.
- **FastStream acknowledges with `XACK`, which keeps the entry in the stream.** broker-kit deletes an
  entry once every group has acknowledged it, but only when a broker-kit group is the last one. On a
  stream FastStream reads, delete what every group has acknowledged from time to time (Redis 8.2+):

  <!-- snippet: integration/stands/interop/ts/frameworks.ts#redis-trim-acked -->

  ```ts
  // Delete the entries every group has acknowledged (Redis 8.2+); unacknowledged ones stay.
  await client.sendCommand(['XTRIM', stream, 'MAXLEN', '0', 'ACKED']);
  ```

  Entries some group has not read or acknowledged yet stay.

- **Delayed messages do not reach FastStream.** broker-kit keeps a delayed message in a sorted set
  per group until it is due, and only broker-kit groups move it into a stream. Do not send with
  `delayMs` or `at` to topics a FastStream service reads.
- **FastStream's layout is versioned** and has changed before; the recipe reads version 1 and leaves
  other entries to broker-kit's own layout. Pin FastStream, and check the recipe when you upgrade
  it.

## When a handler fails

FastStream's default acknowledgement policy, `AckPolicy.REJECT_ON_ERROR`, gives up on a message
whose handler raised. Nothing brings it back:

| Broker   | What the default does on an error                                                          | What the code above sets                       |
| -------- | ------------------------------------------------------------------------------------------ | ---------------------------------------------- |
| RabbitMQ | rejects it without requeue; this queue has no dead-letter exchange, so the message is gone | `ack_policy=AckPolicy.NACK_ON_ERROR`: requeued |
| NATS     | `term()`: the server never delivers it again                                               | `ack_policy=AckPolicy.NACK_ON_ERROR`: `nak()`  |
| Redis    | nothing: the entry stays pending in the group and is never read again                      | `claim_min_idle_time`: read again after 5 s    |

`claim_min_idle_time` is `XREADGROUP ... CLAIM` and needs Redis 8.4 (broker-kit's minimum too) and
redis-py 7.1. In the integration stand the first delivery of every message fails once, and the
reply still arrives on all three brokers.

FastStream's redelivery is not broker-kit's retry. It comes at once on RabbitMQ and NATS and after
the idle time on Redis, with no backoff, no attempt limit and no dead letter: a message that always
fails comes back for good. If that matters, count attempts in the handler and stop: RabbitMQ sets
the header `x-delivery-count` on a redelivered message, NATS has `num_delivered` in the JetStream
metadata of the raw message, and FastStream exposes Redis's count under `delivery_counts` of the
raw message.
