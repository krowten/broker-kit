---
description: Every option of createBus, of a send (enqueue, publish, prepare) and of a consumer (work, subscribe, dead-letter readers), with defaults, in one place.
---

# Configuration

Options are passed in three places: to `createBus`, to each send, and to each consumer. Driver
options are listed on each driver's page: [Memory](../drivers/memory.md#options),
[PostgreSQL](../drivers/postgres.md#options), [RabbitMQ](../drivers/rabbitmq.md#options),
[NATS JetStream](../drivers/nats.md#options), [Redis Streams](../drivers/redis.md#options).
Invalid values throw where they are passed; see [Errors](./errors.md).

The same options with their types: [BusOptions](../api/broker-kit.md#busoptions), [SendOptions](../api/broker-kit.md#sendoptions), [ConsumerOptions](../api/broker-kit.md#consumeroptions).

## `createBus(options)`

| Option              | Default         | Meaning                                                                                                                                                                                           |
| ------------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `driver`            | required        | The backend.                                                                                                                                                                                      |
| `source`            | `broker-kit`    | CloudEvents `source` of every message this bus sends: name the service, e.g. `orders-api`.                                                                                                        |
| `middleware`        | `[]`            | Code around every send and every handler call, outermost first. See [OpenTelemetry](../guides/opentelemetry.md#middleware).                                                                       |
| `shutdownTimeoutMs` | `30_000`        | How long `close()` waits for running handlers before it aborts their `ctx.signal` and releases their messages. `close()` resolves at most 5 s after that, even when the broker no longer answers. |
| `onError`           | `console.error` | Gets errors consumers recover from, with `{ topic, group, phase }`. Throwing from it stops that consumer. See [Errors](./errors.md#while-consumers-run).                                          |

One bus per process is the usual shape: it holds the driver, and `bus.close()` closes every
consumer and then the driver.

## Sending: `enqueue`, `publish`, `prepare`

The third argument of each:

| Option     | Default | Meaning                                                                                                                  |
| ---------- | ------- | ------------------------------------------------------------------------------------------------------------------------ |
| `delayMs`  |         | Deliver no earlier than this many ms from now. Up to the driver's `maxDelayMs`.                                          |
| `at`       |         | Deliver no earlier than this moment, a `Date` or epoch ms. Not together with `delayMs`.                                  |
| `dedupKey` |         | Drop another message with the same key on the same topic within the driver's dedup window (on drivers that deduplicate). |
| `subject`  |         | CloudEvents `subject`: what the message is about, such as an order id. Kept in the envelope.                             |

`source`, `subject` and `dedupKey` must be non-empty strings without line breaks or other control
characters and without spaces at their start or end, so that every driver carries them unchanged;
anything else throws a `TypeError`.

Each resolves with `{ id }`, the message's `ce-id`, once the driver confirmed the message; `prepare`
resolves with the message itself for a [transactional publish](../guides/jobs.md#preparing-a-message-for-a-transaction).

## Consuming: `work`, `subscribe`, `deadLetters(...).consume`

The last argument of each:

| Option        | Default                                      | Meaning                                                                                                                                       |
| ------------- | -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `concurrency` | `1`                                          | Handlers running at once in this consumer.                                                                                                    |
| `maxAttempts` | `5`                                          | Deliveries per message, the first one included, before it is dead-lettered.                                                                   |
| `backoff`     | exponential, 1 s base, ×2, 5 min cap, jitter | Delay before a retry: `{ baseMs, factor, maxMs, jitter }` or `(attempt) => ms`. See [Backoff](../guides/retries-and-dead-letters.md#backoff). |
| `timeoutMs`   | `30_000`                                     | Handler timeout: aborts `ctx.signal`, the attempt counts as failed.                                                                           |
| `leaseMs`     | `timeoutMs + 30_000`, at most `lease.maxMs`  | How long the broker waits for a settle before giving the message to another consumer.                                                         |

How these interact with each broker (lease extension, the longest lease, consumer timeouts) is in
[Jobs](../guides/jobs.md#options) and on the driver pages. A dead-letter reader retries a failing
handler for as long as it fails; `maxAttempts` only caps how far its backoff grows.
