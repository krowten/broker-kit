---
description: Built-in tracing and metrics that follow the OpenTelemetry messaging semantic conventions, plus middleware for your own instrumentation.
---

# OpenTelemetry

broker-kit instruments itself with `@opentelemetry/api`. There is nothing to add to the bus: once
the application registers an OpenTelemetry SDK, spans and metrics appear. Without an SDK the API
is a no-op.

`Middleware` and its contexts are typed in the [API reference](../api/broker-kit.md#middleware-1).

Span names, attributes and metrics follow the
[messaging semantic conventions](https://opentelemetry.io/docs/specs/semconv/messaging/) at version
**1.45.0**. Those conventions are still marked "Development" upstream, so names may change before
they become stable. The tracer and the meter carry the schema URL
`https://opentelemetry.io/schemas/1.45.0`, which lets a backend or the Collector translate the
names when they do; a change of version is noted in the changelog.

## Set up the SDK

The OpenTelemetry Node SDK is the usual way to register one. Its packages pin
`@opentelemetry/api` to one minor version (`sdk-node` 0.301 wants `>=1.10.0 <1.11.0`), and npm
refuses to install packages of two SDK lines next to each other: install the API version the SDK
asks for, and every SDK package from the same release. broker-kit accepts any
`@opentelemetry/api` from 1.9 on.

```sh
npm install @opentelemetry/api@1.10 @opentelemetry/sdk-node@0.301 @opentelemetry/instrumentation@0.301 \
  @opentelemetry/instrumentation-http@0.301 @opentelemetry/instrumentation-pg@0.78
```

Load the SDK before the application with `--import`, so that it is registered before the first
span. This file is the one this project's integration stand runs in a shop of several services
against an OpenTelemetry Collector; the HTTP and `pg` instrumentations are optional, broker-kit
needs none:

<!-- snippet: integration/stands/app/app/telemetry.mjs#otel-node-sdk -->

```js
// The ESM loader hook goes in first, so the instrumentations see the modules the app imports.
import { register } from 'node:module';

register('@opentelemetry/instrumentation/hook.mjs', import.meta.url);

const { NodeSDK } = await import('@opentelemetry/sdk-node');
const { HttpInstrumentation } = await import('@opentelemetry/instrumentation-http');
const { PgInstrumentation } = await import('@opentelemetry/instrumentation-pg');

const sdk = new NodeSDK({ instrumentations: [new HttpInstrumentation(), new PgInstrumentation()] });
sdk.start();

/** Flushes what is buffered; a service calls it last on shutdown. */
export const shutdownTelemetry = () => sdk.shutdown();
```

The SDK reads its exporter, endpoint and service name from the standard environment variables:

```sh
OTEL_SERVICE_NAME=orders-api \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 \
OTEL_TRACES_EXPORTER=otlp OTEL_METRICS_EXPORTER=otlp OTEL_LOGS_EXPORTER=none \
node --import ./telemetry.mjs server.ts
```

On `SIGTERM`, call `shutdownTelemetry()` after `bus.close()`, so the last spans are exported
before the process exits. Import it from `./telemetry.mjs` in the application: Node loads a module
once, so the import returns the SDK that `--import` started.

## Context propagation

Trace context crosses the broker in the W3C `traceparent` and `tracestate` headers, written and
read through the global propagator. A message that carries the trace only in the CloudEvents
`ce-traceparent` extension, which CloudEvents SDKs write, is continued too. The Node SDK registers the W3C propagator by default; with a
hand-assembled setup, register it yourself (`npm install @opentelemetry/core`, from the same
release line as the rest of the SDK):

<!-- snippet: integration/stands/usage/app/opentelemetry.ts#opentelemetry-propagator -->

```ts
import { propagation } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';

propagation.setGlobalPropagator(new W3CTraceContextPropagator());
```

## Spans

| Span              | Kind       | When                                                               |
| ----------------- | ---------- | ------------------------------------------------------------------ |
| `send <topic>`    | `PRODUCER` | `enqueue` and `publish`. Its context is injected into the message. |
| `create <topic>`  | `PRODUCER` | `prepare`: the message is built here and sent later.               |
| `process <topic>` | `CONSUMER` | One delivery, from decoding to settling.                           |

The `process` span's parent is the context extracted from the message, so a trace runs from the
request that enqueued a job through the worker that handled it. A span started inside a handler
is a child of `process` when the SDK has a context manager (the Node SDK does). A message
without trace context starts a new trace.

The span status is `ERROR` when sending fails, and when handling fails for any reason: a handler
error, a timeout, an invalid message. A payload that fails validation on send throws before any
span starts. Retries show up as separate `process` spans with the same
`messaging.message.id`.

Attributes:

| Attribute                       | Value                                                  |
| ------------------------------- | ------------------------------------------------------ |
| `messaging.system`              | The driver name: `postgresql`, `rabbitmq`, `memory`... |
| `messaging.operation.type`      | `send`, `create` or `process`                          |
| `messaging.operation.name`      | Same as the type                                       |
| `messaging.destination.name`    | The topic                                              |
| `messaging.consumer.group.name` | The group (`process` only)                             |
| `messaging.message.id`          | The message id                                         |
| `messaging.message.body.size`   | Body size in bytes                                     |
| `error.type`                    | The error's `name`, on failure                         |

## Metrics

Recorded through the global meter, scope `broker-kit`:

| Metric                               | Type      | Unit        |
| ------------------------------------ | --------- | ----------- |
| `messaging.client.sent.messages`     | Counter   | `{message}` |
| `messaging.client.consumed.messages` | Counter   | `{message}` |
| `messaging.process.duration`         | Histogram | `s`         |

They carry the span attributes above except the message id and body size, plus `error.type` on
failure. `messaging.client.sent.messages` counts messages sent, not messages built: as the
conventions require, `bus.prepare` (the `create` span) does not add to it, so a message published
later through `publishIn` is not counted.

With the `pg` instrumentation of OpenTelemetry, a PostgreSQL consumer's polling queries become root
traces of their own, about two a second per idle consumer. Configure the instrumentation with
`requireParentSpan: true` (`new PgInstrumentation({ requireParentSpan: true })`) to record only
queries that run inside a trace, such as a handler's.

## Middleware

For anything the built-in instrumentation does not cover (logging, tenant headers, metrics of your
own), add middleware. The first middleware in the list is the outermost one:

<!-- snippet: integration/stands/usage/app/opentelemetry.ts#opentelemetry-middleware -->

```ts
import type { Middleware } from 'broker-kit';

const tenant: Middleware = {
	async publish(ctx, next) {
		ctx.headers['x-tenant'] = currentTenant();
		await next();
	},
	async consume(ctx, next) {
		await runAsTenant(ctx.message.headers['x-tenant'], next);
	}
};

const bus = createBus({ driver, middleware: [logging, tenant] });
```

- `publish(ctx, next)` gets the `contract`, the validated `payload` and the mutable `headers` of
  the outgoing message. It runs inside the producer span, for `prepare` too. Not calling `next`
  skips the send. The send then checks every header, so that it reaches consumers unchanged on
  every broker: a name of lowercase letters, digits, `.`, `_` and `-`, and a string value without
  line breaks or other control characters and without spaces at its start or end. Anything else
  fails the send with a `TypeError` naming the header, and nothing is published.
- `consume(ctx, next)` gets the `contract`, the decoded `message` (envelope, headers and the
  validated `payload`), the delivery `attempt` and the `group`. It runs inside the `process`
  span, for valid messages only. Throwing counts as a handler failure. Not calling `next` skips the
  handler, and the message is acknowledged as handled: throw instead to have it retried or
  dead-lettered. The consumer's `timeoutMs` covers the middleware too. When it runs out, the
  attempt fails with `HandlerTimeoutError` and `next()` rejects with it, so a `finally` runs even if
  the handler hangs; catching the error there does not change the outcome.
