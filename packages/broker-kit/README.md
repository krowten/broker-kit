# broker-kit

Background jobs and service-to-service messaging for TypeScript over PostgreSQL, RabbitMQ, NATS
JetStream and Redis Streams. Messages are [CloudEvents](https://cloudevents.io), payloads are
checked with any [Standard Schema](https://standardschema.dev) validator, tracing goes through
[OpenTelemetry](https://opentelemetry.io). Runs on Node 22.17+, Bun and Deno.

**[Documentation](https://krowten.github.io/broker-kit/)** ·
[Getting started](https://krowten.github.io/broker-kit/guides/getting-started/) ·
[Limitations](https://krowten.github.io/broker-kit/reference/limitations/)

- One API for jobs (`enqueue` / `work`) and events (`publish` / `subscribe`, one consumer group per
  service).
- Drivers for PostgreSQL (with transactional enqueue), RabbitMQ, NATS JetStream and Redis Streams,
  plus an in-memory driver for tests. Each is a subpath: `broker-kit/postgres`, ...
- Retries with backoff, a dead-letter topic per group and requeue, the same on every broker.
- Options a driver cannot honour throw where they are passed instead of being ignored.
- Services in other languages read and write the same messages: plain headers and a JSON body (on
  RabbitMQ, the CloudEvents AMQP binding, for AMQP 1.0 and 0-9-1 clients alike).
- OpenTelemetry spans and metrics, and an AsyncAPI 3.0 document from your job and event definitions.

## Install

```sh
npm install broker-kit @opentelemetry/api
npm install pg   # or rhea, @nats-io/transport-node @nats-io/jetstream, redis
```

You create the broker client and pass it in; broker-kit opens no connection with settings of its
own. The RabbitMQ driver calls a `connect` function you give it, and a Redis consumer duplicates
your client for its blocking reads.

## Example

<!-- snippet: integration/stands/usage/app/readme-postgres.ts#readme-postgres -->

```ts
import { createBus, defineJob } from 'broker-kit';
import { postgres } from 'broker-kit/postgres';
import { Pool } from 'pg';
import { z } from 'zod';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), subject: z.string() })
});

const bus = createBus({ driver: postgres({ pool: new Pool() }), source: 'shop' });

bus.work(sendEmail, async ({ to, subject }) => {
	await mailer.send(to, subject);
});

await bus.enqueue(sendEmail, { to: 'ada@example.com', subject: 'Welcome' });
```

## License

MIT
