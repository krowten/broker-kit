---
description: Send and read broker-kit messages from Python, Go or any other language with the broker's own client, finding every name in the AsyncAPI document.
---

# Other languages

A service in another language takes part with nothing from broker-kit: it needs the client of the
broker, the message format and the names. Every message is a [CloudEvents](https://cloudevents.io)
event in binary mode, so the attributes are plain message headers (on RabbitMQ, application
properties of the official CloudEvents AMQP binding) and the body is the JSON payload. The
[Message format](../reference/message-format.md) page has the full rules. The names (the exchange,
queue, subject, stream or key of each topic and group) are in the
[AsyncAPI document](./asyncapi.md#broker-addresses-and-bindings) the broker-kit side generates with
its driver, so no other service has to know how a driver maps a topic to its broker.

This page shows it at work with the code of the `interop` integration stand in the repository. A
TypeScript `orders` service places orders and the other services answer, on every broker:

| Service    | Language and client                                                                                | Broker                | Reads                          | Sends                                             |
| ---------- | -------------------------------------------------------------------------------------------------- | --------------------- | ------------------------------ | ------------------------------------------------- |
| `orders`   | TypeScript, broker-kit                                                                             | all four              | the replies, as group `orders` | `order.placed`                                    |
| `shipping` | Python, [pika](https://pika.readthedocs.io) (AMQP 0-9-1)                                           | RabbitMQ              | `order.placed`, as `shipping`  | `shipment.created`                                |
| `billing`  | Python, [RabbitMQ's AMQP 1.0 client](https://github.com/rabbitmq/rabbitmq-amqp-python-client)      | RabbitMQ              | `order.placed`, as `billing`   | `invoice.created`                                 |
| `shipping` | Python, [nats-py](https://github.com/nats-io/nats.py)                                              | NATS JetStream        | `order.placed`, as `shipping`  | `shipment.created`                                |
| `shipping` | Python, [redis-py](https://github.com/redis/redis-py)                                              | Redis Streams         | `order.placed`, as `shipping`  | `shipment.created`                                |
| `billing`  | Python, [psycopg](https://www.psycopg.org/psycopg3/)                                               | PostgreSQL            | nothing                        | the job `email.send`, the event `invoice.created` |
| `payments` | Go, the [CloudEvents Go SDK](https://github.com/cloudevents/sdk-go), amqp091-go, nats.go, go-redis | RabbitMQ, NATS, Redis | `order.placed`, as `payments`  | `payment.captured`                                |

The stand runs every service in a container against real brokers and checks, for every message in
both directions, the attributes, `content-type`, message id, `traceparent` and body that arrived on
the other side.

The code blocks below are the parts that matter, cut from the stand's files: they use names
(`ASYNCAPI`, the connections, `bus`) that the surrounding file sets up. The complete, runnable
files are in the repository, in
[`integration/stands/interop`](https://github.com/krowten/broker-kit/tree/main/integration/stands/interop):
`python/` and `go/` for the other services, `ts/` for `orders`. The paths in them (`/contract/`)
and the host names (`rabbitmq`, `nats`...) are those of the stand's containers. The Python
services run on Python 3.13 with pika 1.3.2, rabbitmq-amqp-python-client 1.0.1, nats-py 2.16.0,
redis 8.1.0 and psycopg 3.3.9.

## Where the names come from

The `orders` service writes one AsyncAPI document per broker. It lists every group of the system,
the other services' too, so that the document names each group's queue or consumer:

<!-- snippet: integration/stands/interop/ts/contract.ts#interop-ts-asyncapi -->

```ts
import { writeFile } from 'node:fs/promises';

import { generateAsyncApi } from 'broker-kit/asyncapi';

const hosts: Record<string, string> = {
	rabbitmq: 'rabbitmq:5672',
	nats: 'nats:4222',
	redis: 'redis:6379',
	postgres: 'postgres:5432'
};

for (const [broker, driver] of Object.entries(drivers)) {
	const document = await generateAsyncApi({
		driver,
		info: { title: 'Shop', version: '1.0.0' },
		servers: { [broker]: { host: hosts[broker]! } },
		contracts: [orderPlaced, shipmentCreated, invoiceCreated, paymentCaptured, sendEmail],
		// Every group of the system, the other services' too: the document gives each its names.
		consumes: [
			...['shipping', 'billing', 'payments'].map((group) => ({ contract: orderPlaced, group })),
			...[shipmentCreated, invoiceCreated, paymentCaptured].map((contract) => ({
				contract,
				group: 'orders'
			}))
		]
	});
	await writeFile(`/contract/${broker}.json`, JSON.stringify(document, null, 2));
}
```

`drivers` maps a broker name to a driver, the ones the service runs with:

<!-- snippet: integration/stands/interop/ts/drivers.ts#interop-ts-drivers -->

```ts
import rhea from 'rhea';
import { connect } from '@nats-io/transport-node';
import { Pool } from 'pg';
import { createClient } from 'redis';
import { nats } from 'broker-kit/nats';
import { postgres } from 'broker-kit/postgres';
import { rabbitmq } from 'broker-kit/rabbitmq';
import { redis } from 'broker-kit/redis';

const {
	RABBITMQ_HOST = 'localhost',
	NATS_URL = 'nats://localhost:4222',
	REDIS_URL = 'redis://localhost:6379',
	DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit'
} = process.env;

export const openRabbitmq = () =>
	rhea.connect({ host: RABBITMQ_HOST, port: 5672, username: 'broker_kit', password: 'broker_kit' });

export async function createDrivers() {
	const client = createClient({ url: REDIS_URL });
	client.on('error', (error) => console.error(error));
	await client.connect();
	return {
		rabbitmq: rabbitmq({ connect: openRabbitmq }),
		nats: nats({ connection: await connect({ servers: NATS_URL }) }),
		redis: redis({ client }),
		postgres: postgres({ pool: new Pool({ connectionString: DATABASE_URL }) })
	};
}
```

What a service reads from it, by broker. A topic is the channel of the same name
(`channels["order.placed"]`), a group's `receive` operation is `operations["<topic>.<group>.receive"]`:

| Broker         | To send to a topic                                                                                    | To read as a group                                                                                    |
| -------------- | ----------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| RabbitMQ       | `address`: the AMQP 1.0 address of the exchange; `bindings.amqp.exchange.name` for AMQP 0-9-1 clients | `x-amqp-queue`: the queue's `name` and AMQP 1.0 `address`                                             |
| NATS JetStream | `address`: the subject                                                                                | `x-nats-stream` on the channel; `x-nats-consumer`: the durable consumer's `name` and `filterSubjects` |
| Redis Streams  | `address`: the key of the topic's stream                                                              | `x-redis-group`: the consumer group's `name` and the `streams` it reads                               |
| PostgreSQL     | `address`: the `type` argument of the SQL functions; `x-postgres-schema`: their schema                | not supported                                                                                         |

**Start in this order:**

1. The broker-kit side's deploy step creates the topics it publishes and the groups it reads
   (below), and writes the AsyncAPI documents.
2. The other services start and create their own groups.
3. The broker-kit services start and publish.

A group only receives messages published
after it was created, on every broker, so the other services' groups must exist before the first
order goes out. On NATS a consumer can only be added to a stream that exists, and broker-kit
creates a topic's stream when it first uses it, which for a service that only publishes is its
first `publish`: that message has no group yet and is dropped. The `orders` service therefore runs
a deploy step before anything else starts, with `ensure` of the drivers it uses (`drivers` comes
from `createDrivers()`, shown above):

<!-- snippet: integration/stands/interop/ts/contract.ts#interop-ts-ensure -->

```ts
// What `bus.publish` and `bus.subscribe` would create on first use, created up front: the topic the
// orders service publishes (a NATS consumer can only be added to a stream that exists) and the
// groups it reads its replies with, so that no reply sent before the service runs is lost.
for (const driver of Object.values(drivers)) {
	await driver.ensure({
		topics: [
			{ name: orderPlaced.topic, groups: [] },
			...[shipmentCreated, invoiceCreated, paymentCaptured].map((c) => ({
				name: c.topic,
				groups: ['orders']
			})),
			{ name: sendEmail.topic, groups: ['default'] }
		]
	});
}
```

`groups: []` creates the topic alone; the other services then add their own groups to it. On
Redis an outside group can be created first (`XGROUP CREATE ... MKSTREAM`), but the deploy step
keeps the order the same on every broker. The deploy step does not create the other services'
groups for them: each service declares its own group with the settings it consumes with, and on
RabbitMQ a queue declared twice with different arguments fails.

**Jobs.** A job is a topic with one group, `default` (`JOB_GROUP`): another service sends a job to
the job's channel `address` with the same envelope as an event, and a worker in another language
reads the `<job>.default.receive` operation's queue, consumer or group. A job sent before that
group exists is dropped like an event, so `ensure` the job's topic with `groups: ['default']` in
the deploy step too, as above for `email.send`.

**Redis groups read two streams.** `x-redis-group.streams` lists the topic's stream and the
group's own stream (`…:g:<group>:stream`), where broker-kit puts its retries, delayed messages and
requeued dead letters for that group. A group that broker-kit does not consume only needs the
first: nothing else writes to its own stream.

## What a message looks like on the wire

The same event and the same body travel over every broker. What differs is where the attributes go:

| Broker         | Attributes                                                                                                                                           |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| RabbitMQ       | The [CloudEvents AMQP binding](#rabbitmq-the-cloudevents-amqp-binding): application properties `cloudEvents_*`, `content-type` property              |
| NATS JetStream | The [CloudEvents NATS binding](#nats-the-cloudevents-nats-binding): headers `ce-*`, the content type as `ce-datacontenttype`, values percent-encoded |
| Redis Streams  | The `headers` field of the stream entry, a JSON object of `ce-*` and `content-type`; the entry also has `id` and `body`                              |
| PostgreSQL     | The `headers` column of the driver's table, written by the [SQL functions](#postgresql-sending-with-sql)                                             |

The body is the same bytes everywhere: UTF-8 JSON, nothing around it. The driver pages
([RabbitMQ](../drivers/rabbitmq.md), [NATS](../drivers/nats.md), [Redis](../drivers/redis.md),
[PostgreSQL](../drivers/postgres.md)) describe the topology behind the names.

### Required attributes

A message that broker-kit accepts carries these attributes; anything else is optional:

| Attribute     | Header (NATS, Redis, PostgreSQL)            | RabbitMQ                                       | Required | Value                                                              |
| ------------- | ------------------------------------------- | ---------------------------------------------- | -------- | ------------------------------------------------------------------ |
| specversion   | `ce-specversion`                            | application property `cloudEvents_specversion` | yes      | `1.0`                                                              |
| id            | `ce-id`                                     | `cloudEvents_id`                               | yes      | Any unique string                                                  |
| source        | `ce-source`                                 | `cloudEvents_source`                           | yes      | The sending service                                                |
| type          | `ce-type`                                   | `cloudEvents_type`                             | yes      | The job name or the event type: `order.placed`, `shipment.created` |
| content type  | `content-type` (NATS: `ce-datacontenttype`) | the `content-type` property                    | yes      | `application/json`                                                 |
| time          | `ce-time`                                   | `cloudEvents_time`                             | no       | RFC 3339                                                           |
| subject       | `ce-subject`                                | `cloudEvents_subject`                          | no       | What the event is about                                            |
| trace context | `traceparent`                               | application property `traceparent`             | no       | W3C Trace Context                                                  |

A message without the required attributes, or with a body that fails the contract, is moved to the
group's dead-letter queue as `invalid-message`.

### RabbitMQ: the CloudEvents AMQP binding

On RabbitMQ the driver speaks AMQP 1.0 and follows the official
[CloudEvents AMQP binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/amqp-protocol-binding.md)
in binary mode. RabbitMQ converts between AMQP 1.0 and AMQP 0-9-1, so a client of either protocol
reads and writes the same messages. What an outside publisher sends:

|               | AMQP 1.0 client                                                | AMQP 0-9-1 client (`pika`, `amqp091-go`)        |
| ------------- | -------------------------------------------------------------- | ----------------------------------------------- |
| Destination   | address `/exchanges/bk.<topic>` (the topic's fanout exchange)  | exchange `bk.<topic>`, routing key `""`         |
| Attributes    | application properties `cloudEvents_<attribute>`, strings      | headers `cloudEvents_<attribute>`, strings      |
| Content type  | the `content-type` property, `application/json`                | the `content_type` property, `application/json` |
| Message id    | the `message-id` property, the same as `cloudEvents_id`        | `message_id`, the same as `cloudEvents_id`      |
| Durability    | header `durable: true`                                         | `delivery_mode` 2                               |
| Body          | one `data` section with the JSON bytes                         | the JSON bytes                                  |
| Confirm       | wait for the `accepted` outcome (`released`: no queue took it) | publisher confirms (`confirm_delivery`)         |
| Trace context | application property `traceparent`                             | header `traceparent`                            |

The binding allows the prefix `cloudEvents:` as well as `cloudEvents_`; broker-kit writes `_` (the
binding prefers it for JMS clients) and accepts both. Do not use header names starting with `x-`
from an AMQP 0-9-1 client: RabbitMQ turns them into message annotations, which broker-kit does not
read as headers. A reader sees the same names in the other direction: an AMQP 1.0 client gets
application properties and the `content-type` property, an AMQP 0-9-1 client gets headers and
`content_type`.

`order.placed` as the TypeScript service sends it, captured by an AMQP 1.0 reader:

```json
{
	"message_id": "01a1dbe8-a837-7b77-96fe-3870dee69f10",
	"content_type": "application/json",
	"application_properties": {
		"cloudEvents_specversion": "1.0",
		"cloudEvents_id": "01a1dbe8-a837-7b77-96fe-3870dee69f10",
		"cloudEvents_source": "orders",
		"cloudEvents_type": "order.placed",
		"cloudEvents_time": "2026-11-14T21:13:40.151Z",
		"cloudEvents_subject": "o-1001",
		"traceparent": "00-6bc727efb16d2ad93e7ef9c960e49fdf-0e26d8a13ba5b6aa-01"
	},
	"body": "{\"orderId\":\"o-1001\",\"customer\":\"ada@example.com\",\"items\":[{\"sku\":\"KB-87\",\"quantity\":1}]}"
}
```

The same message as `pika` receives it:

```json
{
	"headers": {
		"cloudEvents_id": "01a1dbe8-a837-7b77-96fe-3870dee69f10",
		"cloudEvents_source": "orders",
		"cloudEvents_specversion": "1.0",
		"cloudEvents_subject": "o-1001",
		"cloudEvents_time": "2026-11-14T21:13:40.151Z",
		"cloudEvents_type": "order.placed",
		"traceparent": "00-6bc727efb16d2ad93e7ef9c960e49fdf-0e26d8a13ba5b6aa-01"
	},
	"content_type": "application/json",
	"message_id": "01a1dbe8-a837-7b77-96fe-3870dee69f10",
	"delivery_mode": 2,
	"body": "{\"orderId\":\"o-1001\",\"customer\":\"ada@example.com\",\"items\":[{\"sku\":\"KB-87\",\"quantity\":1}]}"
}
```

`traceparent` is present when the sender has an active OpenTelemetry span.

The CloudEvents Go SDK's AMQP binding writes `cloudEvents:` and broker-kit reads it. The SDK reads
only `cloudEvents:`, though, so it does not recognise a broker-kit message as a CloudEvent; the Go
service below reads the attributes itself.

### NATS: the CloudEvents NATS binding

broker-kit follows the [binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md)'s
binary mode: `ce-<attribute>` for every attribute, the content type as `ce-datacontenttype`, and the
values of `ce-*` headers percent-encoded (space, `"`, `%` and everything outside printable ASCII,
as UTF-8 `%XX`). The CloudEvents Go SDK writes and reads exactly this, so it works with broker-kit
without an extra header; a client without an SDK, such as nats-py below, encodes and decodes the
values itself. `traceparent` stays a plain header. A message that carries the trace only in the
CloudEvents `ce-traceparent` extension is continued as well.

### Redis Streams: broker-kit's own layout

Redis has no CloudEvents binding. An entry of a topic's stream has three fields: `id`, the message
id; `headers`, the headers as a JSON object of strings (`ce-*`, `content-type`, `traceparent`); `body`,
the body. A service adds entries with `XADD` to the channel's address and reads with a consumer group
of its own. The curly braces in the key are the Redis Cluster hash tag, part of the name, not an
AsyncAPI parameter. A plain `XADD` skips what broker-kit's publish script adds: deduplication,
delays, and dropping a message when the topic has no groups yet.

## PostgreSQL: sending with SQL

A service in any language sends jobs and events to the PostgreSQL backend with one SQL call, with no
message format to build: `broker_kit.enqueue` for a job, `broker_kit.publish` for an event.
`broker_kit` is the driver's default `schema`; with another one, call the functions in that schema
(the AsyncAPI document names it in `x-postgres-schema`). The
functions build the CloudEvents headers and run inside your transaction; see
[Publishing from SQL](../drivers/postgres.md#publishing-from-sql). They only send: to read in
another language, use one of the other brokers.

## What is compatible, and what is not

broker-kit is compatible with the standards, not with other job frameworks. A service takes part
when it uses:

- the broker's own client (pika, amqp091-go, nats.go, redis-py, a PostgreSQL driver...) and the
  message format on this page;
- an official CloudEvents SDK, on the brokers that have a CloudEvents binding (AMQP for RabbitMQ,
  NATS), with the one gap of the Go SDK shown above: its AMQP binding does not read
  `cloudEvents_` names;
- a framework that lets you read and write headers and body, or plug in its message layout, such
  as FastStream in Python and Watermill in Go (below).

### FastStream and Watermill

Both were checked in both directions with the interop stand: FastStream 0.7.9, and Watermill 1.5.3
with watermill-amqp 3.1.0, watermill-nats 2.2.0 and watermill-redisstream 1.4.5.

| Library    | Broker         | broker-kit → library                              | library → broker-kit                                        |
| ---------- | -------------- | ------------------------------------------------- | ----------------------------------------------------------- |
| FastStream | RabbitMQ       | Works as it is                                    | Set the CloudEvents attributes [¹](#cloudevents-attributes) |
| FastStream | NATS JetStream | Works as it is                                    | Set the CloudEvents attributes [¹](#cloudevents-attributes) |
| FastStream | Redis Streams  | `entryFormat` [²](#redis-layouts)                 | `entryFormat` [²](#redis-layouts), and the attributes       |
| FastStream | PostgreSQL     | No PostgreSQL broker                              | broker-kit's SQL functions [³](#postgresql-and-frameworks)  |
| Watermill  | RabbitMQ       | Works as it is                                    | Set the CloudEvents attributes [¹](#cloudevents-attributes) |
| Watermill  | NATS JetStream | Works as it is                                    | Set the CloudEvents attributes [¹](#cloudevents-attributes) |
| Watermill  | Redis Streams  | `entryFormat` [²](#redis-layouts)                 | `entryFormat` [²](#redis-layouts), and the attributes       |
| Watermill  | PostgreSQL     | A different model [³](#postgresql-and-frameworks) | broker-kit's SQL functions [³](#postgresql-and-frameworks)  |

"Works as it is" means the library's subscriber reads the topic's exchange or stream (with a queue
or consumer of its own group, named by the [AsyncAPI document](#where-the-names-come-from)) and gets
the JSON payload and broker-kit's CloudEvents attributes as headers or metadata.

#### CloudEvents attributes

A message the other library sends reaches a broker-kit handler only with the CloudEvents attributes
`specversion`, `id`, `source` and `type` (and `subject`, `time` if you use them), under the names of
the broker's binding, and the content type `application/json`:

| Broker         | Attribute `x`                               | Content type                                  |
| -------------- | ------------------------------------------- | --------------------------------------------- |
| RabbitMQ       | header `cloudEvents_x`                      | the AMQP `content-type` property              |
| NATS JetStream | header `ce-x`, value percent-encoded        | header `ce-datacontenttype` or `content-type` |
| Redis Streams  | `ce-x` in the headers `entryFormat` decodes | `content-type` in the same headers            |

FastStream sets the content type itself. On RabbitMQ, broker-kit takes the message id from the AMQP
`message-id` property when there is one, so set it to the `id` attribute. The FastStream and
Watermill recipes show the code for every broker.

#### Redis layouts

FastStream and Watermill write Redis stream entries in layouts of their own. Give the broker-kit
driver an [`entryFormat`](../drivers/redis.md#entry-format) for theirs: the
[FastStream recipe](../recipes/faststream.md) and the [Watermill recipe](../recipes/watermill.md)
have one each. Both libraries acknowledge with `XACK`, which keeps entries in the stream, and do not
see delayed messages; the recipes say what to do.

#### Handler errors

Neither library has broker-kit's retries, backoff or dead letters. With its defaults, FastStream
drops a message whose handler raised on RabbitMQ and NATS and never reads it again on Redis; the
[FastStream recipe](../recipes/faststream.md#when-a-handler-fails) sets the options that bring it
back. Watermill redelivers a message its handler nacked on every broker.

#### PostgreSQL and frameworks

FastStream has no PostgreSQL broker. Watermill's SQL Pub/Sub (`watermill-sql`) keeps a table per
topic and an offsets table per consumer group: a log read by offsets, not a queue of rows that
broker-kit claims, so the two do not share topics, and no format conversion changes that. To send
from Python, Go or anything with a PostgreSQL driver, call broker-kit's
[SQL functions](#postgresql-sending-with-sql); to read, use one of the other brokers.

Frameworks that wrap every message in their own envelope, such as Celery, Dramatiq or Taskiq in
Python and Asynq in Go, cannot read broker-kit messages, and broker-kit cannot read theirs: a
broker-kit job is not a Celery task. Exchange messages with such a service through a thin consumer
of its own, or let it move to one of the options above.

## The Python services

All of them are Python 3.13. Each reads its names from the document the `orders` service wrote and
creates its own group on start. They are deliberately small: no retries and no dead-letter queue of
their own. A real service adds them, or runs its own consumer with the same rules as
[Retries and dead letters](./retries-and-dead-letters.md).

### RabbitMQ, AMQP 0-9-1 with pika

<!-- snippet: integration/stands/interop/python/shipping.py#python-names -->

```py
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
```

A CloudEvent is a dict of headers and the JSON body as bytes:

<!-- snippet: integration/stands/interop/python/shipping.py#python-cloudevent -->

```py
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
```

Declare the topology the way the driver does: a durable fanout exchange per topic, and a durable
quorum queue for the group, bound to the exchange. `x-delivery-limit: -1` keeps RabbitMQ from
dropping a message after 20 failed deliveries.

<!-- snippet: integration/stands/interop/python/shipping.py#python-topology -->

```py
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
```

The handler checks the attributes, builds the reply, publishes it with the `content_type` property
and only then acknowledges the order:

<!-- snippet: integration/stands/interop/python/shipping.py#python-handler -->

```py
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
```

<!-- snippet: integration/stands/interop/python/shipping.py#python-consume -->

```py
channel.basic_qos(prefetch_count=10)
channel.basic_consume(queue, on_message)
print(f"shipping is waiting for orders on {queue}")
channel.start_consuming()
```

### RabbitMQ, AMQP 1.0 with RabbitMQ's client

[`rabbitmq-amqp-python-client`](https://pypi.org/project/rabbitmq-amqp-python-client/) 1.0 builds
on `python-qpid-proton`, which has no Linux wheels on PyPI: the stand's image installs `gcc` and
`libssl-dev` to build it.

<!-- snippet: integration/stands/interop/python/billing.py#amqp10-names -->

```py
import json
from datetime import datetime, timezone

from rabbitmq_amqp_python_client import (
    AMQPMessagingHandler,
    Environment,
    Event,
    ExchangeSpecification,
    ExchangeToQueueBindingSpecification,
    ExchangeType,
    Message,
    QuorumQueueSpecification,
)

SOURCE = "billing"
GROUP = "billing"

# The AsyncAPI document the broker-kit service writes with generateAsyncApi({ driver }). A channel's
# address is the AMQP 1.0 address of its exchange; a receive operation names its group's queue.
with open(ASYNCAPI) as f:
    asyncapi = json.load(f)


def exchange_of(topic: str) -> str:
    return asyncapi["channels"][topic]["bindings"]["amqp"]["exchange"]["name"]


def exchange_address(topic: str) -> str:
    return asyncapi["channels"][topic]["address"]


def queue_of(topic: str, group: str) -> dict:
    return asyncapi["operations"][f"{topic}.{group}.receive"]["x-amqp-queue"]
```

The event is a `Message` with the attributes as application properties and the JSON bytes as its
body, sent as a data section:

<!-- snippet: integration/stands/interop/python/billing.py#amqp10-cloudevent -->

```py
def cloudevent(event_type: str, payload: dict, source: str, subject: str | None = None) -> Message:
    # The CloudEvents AMQP binding, binary mode: the attributes are application properties named
    # cloudEvents_<attribute>, datacontenttype is the content-type property, the body is a data
    # section with the JSON bytes.
    attributes = {
        "cloudEvents_specversion": "1.0",
        "cloudEvents_id": str(uuid.uuid4()),
        "cloudEvents_source": source,
        "cloudEvents_type": event_type,
        "cloudEvents_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    if subject is not None:
        attributes["cloudEvents_subject"] = subject
    return Message(
        body=json.dumps(payload).encode("utf-8"),
        inferred=True,  # bytes go out as a data section
        id=attributes["cloudEvents_id"],
        content_type="application/json",
        durable=True,
        application_properties=attributes,
    )
```

The client declares exchanges, queues and bindings through RabbitMQ's management node over AMQP.
Its queue specification has no field for `x-delivery-limit` or `x-consumer-timeout`, so this queue
keeps RabbitMQ's defaults (a message is dropped after 20 failed deliveries):

<!-- snippet: integration/stands/interop/python/billing.py#amqp10-topology -->

```py
# Topology, as broker-kit declares it: a durable fanout exchange per topic and a durable
# quorum queue per group, bound to it. The client has no setting for x-delivery-limit and
# x-consumer-timeout, so this queue keeps RabbitMQ's defaults for both.
management = connection.management()
for topic in ("order.placed", "invoice.created"):
    management.declare_exchange(
        ExchangeSpecification(name=exchange_of(topic), exchange_type=ExchangeType.fanout)
    )
queue = queue_of("order.placed", GROUP)
management.declare_queue(QuorumQueueSpecification(name=queue["name"]))
management.bind(
    ExchangeToQueueBindingSpecification(
        source_exchange=exchange_of("order.placed"), destination_queue=queue["name"]
    )
)
management.close()
# The accepted outcome is the broker's confirm; publish raises on rejected or released.
publisher = environment.connection()
publisher.dial()
invoices = publisher.publisher(exchange_address("invoice.created"))
```

<!-- snippet: integration/stands/interop/python/billing.py#amqp10-handler -->

```py
class OnOrder(AMQPMessagingHandler):
    def on_amqp_message(self, event: Event):
        message = event.message
        attributes = dict(message.application_properties or {})
        if attributes.get("cloudEvents_specversion") != "1.0" or attributes.get("cloudEvents_type") != "order.placed":
            print(f"dropping a message that is not an order.placed CloudEvent: {attributes}")
            self.delivery_context.discard(event)
            return
        order = json.loads(bytes(message.body))
        print(f"order {order['orderId']} from {attributes['cloudEvents_source']} (id {message.id})")

        reply = cloudevent(
            "invoice.created",
            {"orderId": order["orderId"], "amount": 4200, "currency": "EUR"},
            source=SOURCE,
            subject=attributes.get("cloudEvents_subject"),
        )
        # Keep the trace going: the reply carries the trace context of the order.
        if "traceparent" in attributes:
            reply.application_properties["traceparent"] = attributes["traceparent"]
        # Publish first, accept after: a crash in between gives a duplicate, never a loss.
        invoices.publish(reply)
        print(f"invoice.created sent for {order['orderId']} (id {reply.id})")
        self.delivery_context.accept(event)
```

<!-- snippet: integration/stands/interop/python/billing.py#amqp10-consume -->

```py
consumer = connection.consumer(queue["address"], message_handler=OnOrder(), credit=10)
print(f"billing is waiting for orders on {queue['name']}")
consumer.run()
```

### NATS JetStream with nats-py

<!-- snippet: integration/stands/interop/python/nats_shipping.py#nats-py-names -->

```py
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
```

<!-- snippet: integration/stands/interop/python/nats_shipping.py#nats-py-cloudevent -->

```py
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
```

The group is a durable pull consumer on the topic's stream, with the name and filter subjects from
the document:

<!-- snippet: integration/stands/interop/python/nats_shipping.py#nats-py-consumer -->

```py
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
```

<!-- snippet: integration/stands/interop/python/nats_shipping.py#nats-py-handler -->

```py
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
```

<!-- snippet: integration/stands/interop/python/nats_shipping.py#nats-py-consume -->

```py
print(f"shipping (NATS) is waiting for orders on {subject_of('order.placed')}")
while True:
    try:
        messages = await orders.fetch(10, timeout=5)
    except nats.errors.TimeoutError:
        continue
    for msg in messages:
        await on_message(msg)
```

### Redis Streams with redis-py

<!-- snippet: integration/stands/interop/python/redis_shipping.py#redis-py-names -->

```py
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
```

<!-- snippet: integration/stands/interop/python/redis_shipping.py#redis-py-cloudevent -->

```py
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
```

<!-- snippet: integration/stands/interop/python/redis_shipping.py#redis-py-group -->

```py
# A consumer group of its own on the topic's stream, reading from new entries on ($), like
# broker-kit's groups.
stream, group = stream_of("order.placed"), group_of("order.placed", GROUP)
try:
    r.xgroup_create(stream, group, id="$", mkstream=True)
except redis.ResponseError as error:
    if not str(error).startswith("BUSYGROUP"):
        raise
```

<!-- snippet: integration/stands/interop/python/redis_shipping.py#redis-py-handler -->

```py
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
```

<!-- snippet: integration/stands/interop/python/redis_shipping.py#redis-py-consume -->

```py
print(f"shipping (Redis) is waiting for orders on {stream}")
while True:
    # Block for less than redis-py's socket timeout (5 s by default), or an idle stream raises.
    for _, entries in r.xreadgroup(group, "shipping-1", {stream: ">"}, count=10, block=2000) or []:
        for entry_id, fields in entries:
            on_entry(entry_id, fields)
```

### PostgreSQL with psycopg

The invoice, the job and the event commit together. `headers` carries the trace context:

<!-- snippet: integration/stands/interop/python/postgres_billing.py#postgres-py-send -->

```py
import psycopg
from psycopg.types.json import Jsonb

# One transaction: the invoice, the job and the event are stored together or not at all.
with psycopg.connect(DATABASE_URL) as conn, conn.transaction():
    conn.execute("INSERT INTO invoices (id, total) VALUES (%s, %s)", ("inv-7", 42.0))
    job_id = conn.execute(
        "SELECT broker_kit.enqueue(%s, %s, %s, subject => %s, headers => %s)",
        (
            "email.send",
            Jsonb({"to": "ada@example.com", "template": "invoice"}),
            "billing",
            "inv-7",
            Jsonb({"traceparent": traceparent}),
        ),
    ).fetchone()[0]
    event_id = conn.execute(
        "SELECT broker_kit.publish(%s, %s, %s, subject => %s, headers => %s)",
        (
            "invoice.created",
            Jsonb({"orderId": "o-1001", "amount": 4200, "currency": "EUR"}),
            "billing",
            "o-1001",
            Jsonb({"traceparent": traceparent}),
        ),
    ).fetchone()[0]
```

## The Go service

`payments` is one Go program that runs against the broker named on its command line. It uses the
CloudEvents Go SDK (`github.com/cloudevents/sdk-go/v2` 2.16) to build events, and the SDK's protocol
bindings to encode and decode them where they fit; the brokers' own clients send and receive.

The SDK's AMQP binding (`protocol/amqp/v2`) is written against `github.com/Azure/go-amqp` 0.17 and
pins that version with a `replace` directive, which Go ignores in a dependency. A module that uses
the binding needs the same line in its own `go.mod`, or it does not compile:

```
replace github.com/Azure/go-amqp => github.com/Azure/go-amqp v0.17.0
```

The names come from the document:

<!-- snippet: integration/stands/interop/go/main.go#go-asyncapi -->

```go
// The parts of the AsyncAPI document that broker-kit's generateAsyncApi({ driver }) writes and
// this service reads: channel addresses with their bindings and extensions, and the groups of the
// receive operations.
type Document struct {
	Channels map[string]struct {
		Address  string `json:"address"`
		Bindings struct {
			AMQP struct {
				Exchange struct {
					Name string `json:"name"`
				} `json:"exchange"`
			} `json:"amqp"`
		} `json:"bindings"`
		NATSStream string `json:"x-nats-stream"`
	} `json:"channels"`
	Operations map[string]Receive `json:"operations"`
}

type Receive struct {
	AMQPQueue struct {
		Name string `json:"name"`
	} `json:"x-amqp-queue"`
	NATSConsumer struct {
		Name           string   `json:"name"`
		FilterSubjects []string `json:"filterSubjects"`
	} `json:"x-nats-consumer"`
	RedisGroup struct {
		Name string `json:"name"`
	} `json:"x-redis-group"`
}

func readDocument(path string) (Document, error) {
	var doc Document
	data, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(data, &doc)
	}
	return doc, err
}

// receive is the operation of one group: its id is "<topic>.<group>.receive".
func (d Document) receive(topic, group string) Receive {
	return d.Operations[topic+"."+group+".receive"]
}
```

<!-- snippet: integration/stands/interop/go/main.go#go-cloudevent -->

```go
type Order struct {
	OrderID string `json:"orderId"`
}

type Payment struct {
	OrderID  string `json:"orderId"`
	Amount   int    `json:"amount"`
	Currency string `json:"currency"`
}

// paymentCaptured is the reply to an order, built with the CloudEvents SDK.
func paymentCaptured(order Order, subject string) (cloudevents.Event, error) {
	event := cloudevents.NewEvent()
	event.SetID(uuid.NewString())
	event.SetSource("payments")
	event.SetType("payment.captured")
	event.SetTime(time.Now())
	if subject != "" {
		event.SetSubject(subject)
	}
	err := event.SetData(cloudevents.ApplicationJSON, Payment{order.OrderID, 4200, "EUR"})
	return event, err
}
```

### RabbitMQ

AMQP 0-9-1 (`amqp091-go`) declares the group's queue and reads it; AMQP 1.0 (`go-amqp`, through the
SDK's binding) sends.

<!-- snippet: integration/stands/interop/go/rabbitmq.go#go-rabbitmq-topology -->

```go
// AMQP 0-9-1 for the topology and for reading: a durable quorum queue for the group, bound to the
// topic's fanout exchange, the way broker-kit declares its own. x-delivery-limit -1 keeps RabbitMQ
// from dropping a message after 20 failed deliveries.
func declareGroup(channel *amqp091.Channel, doc Document, topic, group string) (string, error) {
	queue := doc.receive(topic, group).AMQPQueue.Name
	exchange := doc.Channels[topic].Bindings.AMQP.Exchange.Name
	_, err := channel.QueueDeclare(queue, true, false, false, false,
		amqp091.Table{"x-queue-type": "quorum", "x-delivery-limit": -1})
	if err == nil {
		err = channel.QueueBind(queue, "", exchange, false, nil)
	}
	return queue, err
}
```

<!-- snippet: integration/stands/interop/go/rabbitmq.go#go-rabbitmq-read -->

```go
// The SDK's AMQP binding only reads attributes named `cloudEvents:<attribute>`; broker-kit writes
// `cloudEvents_<attribute>`, the separator the binding prefers. So the attributes are read here,
// from the headers an AMQP 0-9-1 client sees.
func readOrder(delivery amqp091.Delivery) (Order, map[string]string, error) {
	attributes := map[string]string{}
	for name, value := range delivery.Headers {
		attributes[name] = fmt.Sprint(value)
	}
	var order Order
	if attributes["cloudEvents_specversion"] != "1.0" || attributes["cloudEvents_type"] != "order.placed" {
		return order, attributes, fmt.Errorf("not an order.placed CloudEvent: %v", attributes)
	}
	return order, attributes, json.Unmarshal(delivery.Body, &order)
}
```

<!-- snippet: integration/stands/interop/go/rabbitmq.go#go-rabbitmq-send -->

```go
// AMQP 1.0 for sending: the SDK's AMQP binding writes the event into a go-amqp message (attributes
// as `cloudEvents:<attribute>` application properties, which broker-kit reads too), sent to the
// channel address, the AMQP 1.0 address of the topic's exchange. broker-kit reads the trace
// context from a `traceparent` application property, or from the CloudEvents extension when there
// is none; the property is set here because other AMQP tools look for it.
func sendPayment(ctx context.Context, sender *amqp.Sender, event cloudevents.Event, traceparent string) (*amqp.Message, error) {
	message := &amqp.Message{}
	if err := ceamqp.WriteMessage(ctx, binding.ToMessage(&event), message); err != nil {
		return nil, err
	}
	message.Header = &amqp.MessageHeader{Durable: true}
	message.Properties.MessageID = event.ID()
	if traceparent != "" {
		message.ApplicationProperties["traceparent"] = traceparent
	}
	// Send waits for the broker's outcome: accepted means stored.
	return message, sender.Send(ctx, message)
}
```

A `traceparent` set as a CloudEvents extension travels as `cloudEvents:traceparent` (on NATS,
`ce-traceparent`). broker-kit continues the trace from it when the message has no `traceparent` of
its own, but other tools on the wire look for the plain property or header, so set that, as here.

### NATS JetStream

`nats.go`'s `jetstream` package with the SDK's NATS binding (`protocol/nats_jetstream/v2`) for the
encoding. The binding's own sender and consumer use the older JetStream API, and its sender creates
a stream of its own when it finds none, so the stand does not use them.

<!-- snippet: integration/stands/interop/go/nats.go#go-nats-consumer -->

```go
// A durable consumer for the group on the topic's stream, configured like broker-kit's own:
// explicit acks, unlimited redeliveries, only messages published from now on.
func createConsumer(ctx context.Context, js jetstream.JetStream, doc Document, topic, group string) (jetstream.Consumer, error) {
	consumer := doc.receive(topic, group).NATSConsumer
	return js.CreateOrUpdateConsumer(ctx, doc.Channels[topic].NATSStream, jetstream.ConsumerConfig{
		Durable:        consumer.Name,
		FilterSubjects: consumer.FilterSubjects,
		AckPolicy:      jetstream.AckExplicitPolicy,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		MaxDeliver:     -1,
	})
}
```

<!-- snippet: integration/stands/interop/go/nats.go#go-nats-read -->

```go
// The SDK's NATS binding reads broker-kit's headers: `ce-*`, `ce-datacontenttype` included.
func readEvent(ctx context.Context, msg jetstream.Msg) (*cloudevents.Event, error) {
	return binding.ToEvent(ctx, cejs.NewMessage(&nats.Msg{Header: msg.Headers(), Data: msg.Data()}))
}
```

<!-- snippet: integration/stands/interop/go/nats.go#go-nats-send -->

```go
// The SDK's NATS binding writes the headers and the body; the message goes out with nats.go's
// JetStream client to the channel address, the topic's subject. The one header added is
// `traceparent`, the primary trace context for broker-kit (it would also take the CloudEvents
// `ce-traceparent` extension, which SDKs write when the distributed tracing extension is set).
func publishPayment(ctx context.Context, js jetstream.JetStream, subject string, event cloudevents.Event, traceparent string) (*nats.Msg, error) {
	var body bytes.Buffer
	header, err := cejs.WriteMsg(ctx, binding.ToMessage(&event), &body)
	if err != nil {
		return nil, err
	}
	if traceparent != "" {
		header.Set("traceparent", traceparent)
	}
	msg := &nats.Msg{Subject: subject, Header: header, Data: body.Bytes()}
	// The message id doubles as the deduplication id: a retried publish is stored once.
	_, err = js.PublishMsg(ctx, msg, jetstream.WithMsgID(event.ID()))
	return msg, err
}
```

### Redis Streams

There is no SDK binding for Redis; `go-redis` reads and writes the entries.

<!-- snippet: integration/stands/interop/go/redis.go#go-redis-group -->

```go
// A consumer group of its own on the topic's stream, reading from new entries on, like broker-kit's
// groups.
func createGroup(ctx context.Context, rdb *redis.Client, doc Document, topic, group string) (string, string, error) {
	stream, name := doc.Channels[topic].Address, doc.receive(topic, group).RedisGroup.Name
	err := rdb.XGroupCreateMkStream(ctx, stream, name, "$").Err()
	if err != nil && strings.HasPrefix(err.Error(), "BUSYGROUP") {
		err = nil
	}
	return stream, name, err
}
```

<!-- snippet: integration/stands/interop/go/redis.go#go-redis-entry -->

```go
// There is no CloudEvents binding for Redis. A broker-kit entry has three fields: id (the message
// id), headers (a JSON object: the CloudEvents attributes as ce-*, content-type, traceparent) and
// body.
func readEntry(entry redis.XMessage) (map[string]string, []byte, error) {
	headers := map[string]string{}
	h, _ := entry.Values["headers"].(string)
	err := json.Unmarshal([]byte(h), &headers)
	body, _ := entry.Values["body"].(string)
	return headers, []byte(body), err
}

func entry(headers map[string]string, body []byte) (map[string]any, error) {
	h, err := json.Marshal(headers)
	return map[string]any{"id": headers["ce-id"], "headers": string(h), "body": body}, err
}
```

<!-- snippet: integration/stands/interop/go/redis.go#go-redis-read -->

```go
streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
	Group:    name,
	Consumer: "payments-1",
	Streams:  []string{stream, ">"},
	Count:    10,
	Block:    5 * time.Second,
}).Result()
```

<!-- snippet: integration/stands/interop/go/redis.go#go-redis-reply -->

```go
reply, err := paymentCaptured(order, headers["ce-subject"])
if err != nil {
	return err
}
out := map[string]string{
	"ce-specversion": reply.SpecVersion(),
	"ce-id":          reply.ID(),
	"ce-source":      reply.Source(),
	"ce-type":        reply.Type(),
	"ce-time":        reply.Time().UTC().Format(time.RFC3339Nano),
	"ce-subject":     reply.Subject(),
	"content-type":   reply.DataContentType(),
}
if traceparent := headers["traceparent"]; traceparent != "" {
	out["traceparent"] = traceparent
}
values, err := entry(out, reply.Data())
if err != nil {
	return err
}
if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: replies, Values: values}).Err(); err != nil {
	return err
}
// Acknowledge, and delete the entry once every group of the stream has (Redis 8.2+), as
// broker-kit does: a plain XACK would leave it in the stream for good.
if err := rdb.Do(ctx, "XACKDEL", stream, name, "ACKED", "IDS", 1, message.ID).Err(); err != nil {
	return err
}
```

## The TypeScript service

The contracts are shared with `orders` only; the other services know them as the JSON shapes above.

<!-- snippet: integration/stands/interop/ts/contracts.ts#interop-ts-contracts -->

```ts
import { defineEvent, defineJob } from 'broker-kit';
import { z } from 'zod';

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({
		orderId: z.string(),
		customer: z.string(),
		items: z.array(z.object({ sku: z.string(), quantity: z.number().int().positive() }))
	}),
	description: 'A customer placed an order'
});

// Published by the Python shipping services (pika, nats-py, redis-py).
export const shipmentCreated = defineEvent({
	type: 'shipment.created',
	schema: z.object({ orderId: z.string(), carrier: z.string(), trackingNumber: z.string() }),
	description: 'A parcel for an order was handed to a carrier'
});

// Published by the Python billing services (AMQP 1.0, and psycopg on PostgreSQL).
export const invoiceCreated = defineEvent({
	type: 'invoice.created',
	schema: z.object({ orderId: z.string(), amount: z.number().int(), currency: z.string() }),
	description: 'An invoice for an order was issued'
});

// Published by the Go payments service (RabbitMQ, NATS, Redis).
export const paymentCaptured = defineEvent({
	type: 'payment.captured',
	schema: z.object({ orderId: z.string(), amount: z.number().int(), currency: z.string() }),
	description: 'The payment for an order was captured'
});

// Enqueued by the Python billing service on PostgreSQL, with SQL.
export const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.string(), template: z.string() }),
	description: 'Send a transactional email'
});
```

`orders` creates one bus per driver and subscribes to the replies:

<!-- snippet: integration/stands/interop/ts/orders.ts#interop-ts-subscribe -->

```ts
const shipments = bus.subscribe(
	shipmentCreated,
	'orders',
	({ orderId, carrier, trackingNumber }, ctx) => {
		console.log(
			`order ${orderId} shipped with ${carrier}, tracking ${trackingNumber} ` +
				`(event from "${ctx.event.source}", id ${ctx.event.id})`
		);
	}
);
const invoices = bus.subscribe(invoiceCreated, 'orders', ({ orderId, amount, currency }, ctx) => {
	console.log(
		`order ${orderId} invoiced ${amount} ${currency} ` +
			`(event from "${ctx.event.source}", id ${ctx.event.id})`
	);
});
await Promise.all([shipments.ready, invoices.ready]);
```

On PostgreSQL a worker and a subscriber handle what the Python billing service sent with SQL:

<!-- snippet: integration/stands/interop/ts/orders.ts#interop-ts-postgres -->

```ts
// The job and the event the Python billing service sends with broker_kit.enqueue and .publish.
const mailer = pgBus.work(sendEmail, ({ to, template }, ctx) => {
	console.log(`email "${template}" to ${to} (job from "${ctx.event.source}", id ${ctx.event.id})`);
});
const billed = pgBus.subscribe(invoiceCreated, 'orders', ({ orderId, amount }, ctx) => {
	console.log(`order ${orderId} invoiced ${amount} (event from "${ctx.event.source}" over SQL)`);
});
```

Then it places two orders on each broker:

<!-- snippet: integration/stands/interop/ts/orders.ts#interop-ts-publish -->

```ts
for (const orderId of ['o-1001', 'o-1002']) {
	await bus.publish(
		orderPlaced,
		{ orderId, customer: 'ada@example.com', items: [{ sku: 'KB-87', quantity: 1 }] },
		{ subject: orderId }
	);
	console.log(`placed order ${orderId}`);
}
```

The TypeScript side runs with an OpenTelemetry SDK in the stand. The order's `traceparent` reaches
every service, each copies it onto its reply, and the stand checks that the replies come back in the
trace of the order. See [OpenTelemetry](./opentelemetry.md).

## Testing against a message from another service

To test a handler against the bytes a service in another language sends, without a broker, publish
raw messages through the in-memory driver; see
[Testing](./testing.md#messages-from-other-services).
