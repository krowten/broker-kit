---
description: Install broker-kit, run a first job with the in-memory driver, then switch to a real broker.
---

# Getting started

## Install

```sh
npm install broker-kit @opentelemetry/api
```

`@opentelemetry/api` is a required peer dependency. It does nothing until your application
registers an OpenTelemetry SDK (see [OpenTelemetry](./opentelemetry.md)). broker-kit runs on Node
22.17+, Bun and Deno.

Payloads are described with a [Standard Schema](https://standardschema.dev) validator. The examples
use Zod; Valibot, ArkType and TypeBox (through [`typebox-standard-schema`](https://krowten.github.io/typebox-standard-schema/)) work the same way.

## A first job

A contract names the job and describes its payload:

<!-- snippet: integration/stands/usage/app/getting-started/contracts.ts#getting-started-contract -->

```ts
import { defineJob } from 'broker-kit';
import { z } from 'zod';

export const resizeImage = defineJob({
	name: 'image.resize',
	schema: z.object({ url: z.url(), width: z.number().int().positive() }),
	description: 'Resize an uploaded image'
});
```

A bus connects contracts to a driver. The in-memory driver keeps everything in the process, which
is enough to try things out and to write tests:

<!-- snippet: integration/stands/usage/app/getting-started/main.ts#getting-started-bus -->

```ts
import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { resizeImage } from './contracts.ts';

const bus = createBus({ driver: memory(), source: 'media-service' });

// A worker: starts consuming right away.
bus.work(resizeImage, async ({ url, width }, ctx) => {
	await resize(url, width, { signal: ctx.signal });
});

// Anywhere else in the application:
await bus.enqueue(resizeImage, { url: 'https://example.com/cat.png', width: 640 });

// On shutdown: waits for running handlers, then closes the driver.
await bus.close();
```

`enqueue` validates the payload and throws a `ValidationError` before anything is sent. The
handler receives the validated payload again, checked on arrival, so a message from an older or
foreign producer cannot reach it in the wrong shape.

Read on in [Jobs](./jobs.md), [Events](./events.md) and
[Retries and dead letters](./retries-and-dead-letters.md).

## Switching to a real broker

Only the driver changes. Each backend has its own subpath:

| Backend        | Import                |
| -------------- | --------------------- |
| PostgreSQL     | `broker-kit/postgres` |
| RabbitMQ       | `broker-kit/rabbitmq` |
| NATS JetStream | `broker-kit/nats`     |
| Redis Streams  | `broker-kit/redis`    |

You create the broker client yourself and pass it to the driver; broker-kit opens no connection
with settings of its own (the Redis driver duplicates your client for its blocking reads, and the
PostgreSQL driver keeps one connection of your pool for `LISTEN`). Each driver page lists its options and what the backend supports. Contracts,
workers and `enqueue` calls stay exactly as they are.

Drivers differ in what the backend can do: the longest delay, the longest lease, whether
`dedupKey` is supported, the largest message. broker-kit checks your options against the
driver when you call `enqueue` or create a worker, and throws instead of silently doing something
else.

## Bundling

broker-kit is ESM with no side effects, so a bundler keeps only what you import: an app that uses
the memory driver alone does not carry the other drivers or their clients. The broker clients
(`pg`, `rhea`, the NATS client) are CommonJS. When esbuild bundles them into an ESM bundle, give
the bundle a `require` or it fails at run time with `Dynamic require of "crypto" is not supported`:

```sh
esbuild app.ts --bundle --platform=node --format=esm --outfile=dist/app.mjs \
  --banner:js="import{createRequire as r}from'node:module';const require=r(import.meta.url);"
```

A CommonJS bundle (`--format=cjs`), Vite's SSR build and bundles that keep dependencies external
need nothing extra. The integration stand builds all of these and runs them on Node.
