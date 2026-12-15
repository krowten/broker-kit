---
sidebar: Overview
description: Background jobs and service-to-service messaging for TypeScript over PostgreSQL, RabbitMQ, NATS JetStream and Redis Streams.
---

# broker-kit

One API for background jobs and messaging between services, whatever broker runs underneath.

> [!NOTE]
> **Version 0.x.** The API can still change between minor versions; every change is in the
> [changelog](https://github.com/krowten/broker-kit/blob/main/packages/broker-kit/CHANGELOG.md).
> Known gaps are listed in [Limitations](./reference/limitations.md).

broker-kit runs background jobs and delivers messages between services on top of the broker you
already have: PostgreSQL, RabbitMQ, NATS JetStream or Redis Streams. Switching brokers means
switching the driver, not rewriting the code that sends and handles messages.

<!-- snippet: integration/stands/usage/app/home.ts#home -->

```ts
import { createBus, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), subject: z.string() })
});

const bus = createBus({ driver: memory() });

bus.work(sendEmail, async ({ to, subject }) => {
	await mailer.send(to, subject);
});

await bus.enqueue(sendEmail, { to: 'ada@example.com', subject: 'Welcome' });
```

- **Standard messages.** Every message is a [CloudEvents](https://cloudevents.io) event, so a
  service written in any language can enqueue a job without this library.
- **Typed contracts.** Payloads are described with any [Standard Schema](https://standardschema.dev)
  validator (Zod, Valibot, ArkType, TypeBox through [`typebox-standard-schema`](https://krowten.github.io/typebox-standard-schema/)) and checked
  on both ends.
- **Retries and dead letters** with backoff, the same semantics on every broker.
- **Tracing** through [OpenTelemetry](https://opentelemetry.io) out of the box.

Start with [Getting started](./guides/getting-started.md).
