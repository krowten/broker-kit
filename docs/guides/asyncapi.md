---
description: Generate an AsyncAPI 3.0 document from your job and event contracts.
---

# AsyncAPI

`broker-kit/asyncapi` turns your contracts into an [AsyncAPI 3.0](https://www.asyncapi.com/docs/reference/specification/v3.0.0) document. It only reads the contracts, so it needs no broker connection, and it is runtime-agnostic. Given a driver, it also writes down where each topic and group live on the broker, so that a service in [another language](./other-languages.md) finds its exchange, queue, subject, stream or key in the document.

Every option is typed in the [API reference](../api/broker-kit/asyncapi.md).

## What is generated

- One channel per contract, with the topic as its address (with a driver, the broker address).
- One message per contract: the payload JSON Schema, the contract's `description`, `contentType: application/json`, and a header schema for the [CloudEvents headers](../reference/message-format.md) (`ce-specversion`, `ce-id`, `ce-source`, `ce-type`, `ce-time`, `ce-subject`, `content-type`, `traceparent`, `tracestate`), and `bk-requeued-from`, which a requeued dead letter carries. With a driver the headers have the names the broker carries, see [below](#broker-addresses-and-bindings).
- Operations: a job gets a `send` and a `receive` operation. An event gets a `send` operation, plus one `receive` operation for every `{ contract, group }` you list in `consumes`.
- For each `receive` operation, a dead-letter channel (`<topic>.<group>.dlq`) with the same payload and the `bk-dead-letter-*` headers. Only those are required there: a letter with reason `invalid-message` holds the headers and body as they were received, which may lack the CloudEvents attributes or break the payload schema. On NATS a letter at the edge of `max_payload` may lack some of the `bk-dead-letter-*` headers as well.

The output is a plain object with sorted keys, so you can commit the file and review diffs. The ids
are stable: channels are named after their topic, operations `<topic>.send` and
`<topic>.<group>.receive`.

## Example

<!-- snippet: integration/stands/usage/app/asyncapi/generate.ts#asyncapi-generate -->

```ts
import { writeFile } from 'node:fs/promises';

import { generateAsyncApi } from 'broker-kit/asyncapi';

import { orderPlaced, sendEmail } from './contracts.ts';

const document = generateAsyncApi({
	info: { title: 'Shop', version: '1.0.0' },
	servers: { main: { host: 'localhost:5432', protocol: 'postgres' } },
	contracts: [sendEmail, orderPlaced],
	// The event groups this service owns.
	consumes: [{ contract: orderPlaced, group: 'billing' }]
});

await writeFile('asyncapi.json', JSON.stringify(document, null, 2));
```

Open `asyncapi.json` in [AsyncAPI Studio](https://studio.asyncapi.com) to browse it.

## Broker addresses and bindings

Pass the driver your service runs with, and the generator asks it where each topic and group live.
The driver only names things: nothing is created on the broker and nothing is sent. With a driver
`generateAsyncApi` returns a promise, and a server takes its `protocol` from the driver. The
protocol is only written on a server, so pass `servers` for it to appear in the document. This
example continues the one above: `sendEmail`, `orderPlaced` and the imports come from it.

<!-- snippet: integration/stands/usage/app/asyncapi/generate.ts#asyncapi-driver -->

```ts
import { connect } from '@nats-io/transport-node';
import { nats } from 'broker-kit/nats';

const connection = await connect({ servers: 'nats://localhost:4222' });

// The driver only names things here: nothing is created on the server.
const described = await generateAsyncApi({
	driver: nats({ connection }),
	info: { title: 'Shop', version: '1.0.0' },
	servers: { main: { host: 'localhost:4222' } },
	contracts: [sendEmail, orderPlaced],
	consumes: [{ contract: orderPlaced, group: 'billing' }]
});

await writeFile('asyncapi.json', JSON.stringify(described, null, 2));
await connection.close();
```

`consumes` can list other services' groups too: each gets a `receive` operation with its queue or
consumer name, so that a service without broker-kit can read the name its group would have.

What each driver adds. The names come from the same functions the driver publishes and consumes
with, prefix, escaping and hashing included:

| Driver     | Server `protocol`             | Channel `address`                                        | Channel bindings and extensions                                        | `receive` operation                                        |
| ---------- | ----------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------------- |
| RabbitMQ   | `amqp`, `protocolVersion` 1.0 | `/exchanges/bk.order.placed`, the AMQP 1.0 address       | `bindings.amqp`: the fanout exchange (`is: routingKey`, binding 0.3.0) | `x-amqp-queue`: `name` and AMQP 1.0 `address` of the queue |
| NATS       | `nats`                        | `bk.order_pplaced`, the subject                          | `x-nats-stream`: the stream                                            | `x-nats-consumer`: durable `name`, `filterSubjects`        |
| Redis      | `redis`                       | `bk:{order.placed}:stream`, the key of the stream        | none                                                                   | `x-redis-group`: consumer group `name`, the `streams`      |
| PostgreSQL | `postgres`                    | `order.placed`, the `type` argument of the SQL functions | `x-postgres-schema`: the schema of `enqueue` and `publish`             | none: other languages only send                            |

The [official bindings](https://github.com/asyncapi/bindings) are used where they say something:
the `amqp` binding describes RabbitMQ's exchanges whichever AMQP version a client speaks. The
`amqp1`, `redis` and `nats` channel bindings are empty placeholders, and the `nats` operation
binding's `queue` is a core NATS queue group, not a JetStream consumer, so the rest is in
specification extensions (`x-...`). The extensions are part of broker-kit's public contract, with the
fields listed above.

A channel of the NATS driver from the document above:

```json
{
	"address": "bk.order_pplaced",
	"x-nats-stream": "bk_order_pplaced",
	"messages": { "order.placed": { "$ref": "#/components/messages/order.placed" } }
}
```

and its `receive` operation for the group `billing`:

```json
{
	"action": "receive",
	"channel": { "$ref": "#/channels/order.placed" },
	"messages": [{ "$ref": "#/channels/order.placed/messages/order.placed" }],
	"x-nats-consumer": {
		"filterSubjects": ["bk.order_pplaced", "bk.order_pplaced.g.billing"],
		"name": "billing"
	}
}
```

Two things to know when reading the document:

- **Header names.** Without a driver, the message `headers` schema uses the library's names
  (`ce-id`, `content-type`...), which is what PostgreSQL and Redis store. With a driver it uses the
  names the broker carries:
  - RabbitMQ, the CloudEvents AMQP binding: application properties `cloudEvents_id`,
    `cloudEvents_type`...; the content type is the AMQP `content-type` property, so it is not in
    the schema (the message's `contentType` says it). In a dead-letter channel the
    `bk-dead-letter-*` fields are message annotations, `x-opt-bk-dead-letter-reason` and so on,
    not application properties.
  - NATS, the CloudEvents NATS binding: `ce-datacontenttype` instead of `content-type`. The
    values of `ce-*` headers are percent-encoded on the wire, which the schema does not show.

  See [Message format](../reference/message-format.md). The schema also describes what broker-kit
  sends (`application/json`, a UUIDv7 `ce-id`), which is stricter than what it accepts: any
  `application/json` or `+json` content type and any unique id.

- **Dead letters.** Every group's dead-letter topic has a channel, but no `receive` operation:
  read dead letters with `bus.deadLetters(...)`, which takes care of the `dlq` group.
- **Redis keys.** The curly braces in a Redis address are the Cluster hash tag, part of the key, not
  an AsyncAPI channel parameter; the channels have no `parameters`.

A driver without `describe` (the in-memory driver, or one of your own that does not implement it)
makes the generator throw rather than leave the addresses out silently.

## JSON Schema from your schema library

Payload schemas come from the [Standard JSON Schema](https://standardschema.dev/json-schema) interface (`~standard.jsonSchema`). The generator asks for the output side of the schema, which is what the sender puts on the wire (defaults filled in, see [Jobs](./jobs.md#defining-a-job)), targeting `draft-07`, the dialect AsyncAPI 3.0 uses by default.

- Zod 4.2+, ArkType and TypeBox (through [`typebox-standard-schema`](https://krowten.github.io/typebox-standard-schema/)) implement it.
- Valibot does not. Wrap the schema with `toStandardJsonSchema` from `@valibot/to-json-schema`, or use an override.

## Overrides

Pass `{ contract, jsonSchema }` in place of a contract to use a hand-written JSON Schema:

<!-- snippet: integration/stands/usage/app/asyncapi/generate.ts#asyncapi-override -->

```ts
generateAsyncApi({
	info: { title: 'Shop', version: '1.0.0' },
	contracts: [{ contract: legacyEvent, jsonSchema: { type: 'object', required: ['id'] } }]
});
```

A schema without Standard JSON Schema and without an override makes the generator throw an error that names the contract.

The generator also throws a `TypeError`, before it describes anything, when:

- two contracts share a topic (one would replace the other's channel);
- `consumes` lists a contract missing from `contracts`, a job, a group name that breaks the
  [naming rules](concepts.md#topic-and-group), or `dlq`, the group of dead-letter topics;
- the document would contain a cycle, through a `jsonSchema` or `info` you passed in.
