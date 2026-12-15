# broker-kit

Background jobs and service-to-service messaging for TypeScript over PostgreSQL, RabbitMQ, NATS
JetStream and Redis Streams. Messages are [CloudEvents](https://cloudevents.io), payloads are
checked with any [Standard Schema](https://standardschema.dev) validator, tracing goes through
[OpenTelemetry](https://opentelemetry.io).

> **Version 0.x.** The API can still change between minor versions; every change is in the
> [changelog](packages/broker-kit/CHANGELOG.md). Known gaps are listed in
> [Limitations](docs/reference/limitations.md).

## Features

- One API for jobs (`enqueue` / `work`) and events (`publish` / `subscribe`, one consumer group per
  service).
- Drivers for PostgreSQL (with transactional enqueue), RabbitMQ, NATS JetStream and Redis
  Streams, plus an in-memory driver for tests.
- Typed contracts with any Standard Schema validator, checked on both ends.
- Retries with backoff, dead-letter topics and requeue, the same on every broker.
- Delays, deduplication and lease extension where the backend allows; options the driver cannot
  honour throw instead of being ignored.
- Tracing and metrics through OpenTelemetry, and AsyncAPI 3.0 generation.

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

## Documentation

The Markdown sources live in [`docs`](docs/index.md):

- [Tutorial](docs/guides/tutorial.md): an order service from an empty folder, with an HTTP API, a
  worker process, PostgreSQL, tests and deployment.
- [Guides](docs/guides/getting-started.md): getting started, concepts, jobs, events, retries and
  dead letters, testing, OpenTelemetry, AsyncAPI, writing a driver.
- [Recipes](docs/recipes/idempotent-handlers.md): idempotent handlers, periodic jobs, large
  payloads, monitoring, a production checklist.
- [Drivers](docs/drivers/overview.md): an overview with a capability table, and one page
  per backend.
- [Reference](docs/reference/configuration.md): configuration, errors, message format,
  limitations, a comparison with BullMQ.
- [Other languages](docs/guides/other-languages.md): services in Python and Go that send and read
  broker-kit messages on every broker.

## Repository layout

| Path                  | What                                                                                            |
| --------------------- | ----------------------------------------------------------------------------------------------- |
| `packages/broker-kit` | The library: one npm package, one subpath per driver                                            |
| `docs`                | The documentation, plain Markdown                                                               |
| `site`                | Builds `docs` into the website ([svelte-edda](https://krowten.github.io/svelte-edda/), TypeDoc) |
| `integration`         | The integration stand: the packed library on Node, real brokers                                 |
| `compose.yaml`        | PostgreSQL, RabbitMQ, NATS and Redis for local development                                      |

## Development

Requires [Bun](https://bun.com) 1.4+ and Docker.

```bash
bun install
bun run services:up   # start PostgreSQL, RabbitMQ, NATS and Redis
bun run check         # type check every workspace
bun run test
bun run build         # build the library into packages/broker-kit/dist
bun run docs:dev      # documentation site
bun run fmt
```

The integration stand in [`integration/`](integration/README.md) checks the packed package on
Node, Bun and Deno against real brokers, including broker failures and services in other languages.
See [CONTRIBUTING.md](CONTRIBUTING.md) before you open a pull request, and
[SECURITY.md](SECURITY.md) to report a vulnerability.

## License

[MIT](LICENSE)
