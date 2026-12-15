---
description: Define jobs, enqueue them now or later, and run workers with concurrency, timeouts and graceful shutdown.
---

# Jobs

A job is work that one worker does once: send an email, resize an image, charge a card. Every
worker of a job shares one consumer group, `JOB_GROUP` (`default`), so each job is handled by one of
them.

`Bus`, `ConsumerOptions` and the handler context are typed in the [API reference](../api/broker-kit.md#bus).

## Defining a job

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-define -->

```ts
import { defineJob } from 'broker-kit';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), template: z.string(), retries: z.number().default(0) }),
	description: 'Send a transactional email'
});
```

`name` is also the topic. Names use lowercase letters, digits, `.`, `_` and `-`, up to 100
characters, and may not end in `.dlq`. `schema` is any Standard Schema: senders pass its input type, handlers receive its
output type (here `retries` is optional when sending and always present in the handler). The
payload travels as JSON, so it must survive `JSON.stringify` and validate again on arrival: use
ISO strings rather than `Date` objects.

Any library that implements Standard Schema works: [Zod](https://zod.dev),
[Valibot](https://valibot.dev), [ArkType](https://arktype.io), or
[TypeBox](https://github.com/sinclairzx81/typebox) through
[`typebox-standard-schema`](https://krowten.github.io/typebox-standard-schema/). The same kind of
contract with TypeBox:

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-typebox -->

```ts
import { Type } from 'typebox-standard-schema';

const resizeImage = defineJob({
	name: 'image.resize',
	schema: Type.Object({
		url: Type.String({ format: 'uri' }),
		width: Type.Integer({ minimum: 1 }),
		format: Type.Enum(['webp', 'png'], { default: 'webp' })
	})
});
```

The schema runs twice: on the sender, whose output is what goes on the wire, and on the worker,
which parses that output as its input. A transform must therefore give the same result when it
runs on its own output: trimming or lower-casing a string is safe, `n => n * 10` multiplies twice
(`2` sent, `200` handled) and nothing reports it. Defaults are safe too.

The contract is a plain object (`kind`, `name`, `topic`, `schema`, `description`), so it can live
in a package shared by producers and workers.

## Enqueueing

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-enqueue -->

```ts
const { id } = await bus.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });
```

The promise resolves once the driver confirmed the message. `id` is the CloudEvents id, a UUIDv7.
It is also returned when nothing was delivered: for a job dropped as a duplicate of a `dedupKey`
(the job that does get delivered keeps the id of the first send), and when a publish middleware
did not call `next()`. The caller cannot tell those apart from a delivery; record the outcome in
the middleware or check the dedup key yourself when it matters. Options:

| Option     | Meaning                                                                        |
| ---------- | ------------------------------------------------------------------------------ |
| `delayMs`  | Deliver no earlier than this many ms from now.                                 |
| `at`       | Deliver no earlier than this moment, a `Date` or epoch ms. Not with `delayMs`. |
| `dedupKey` | Drop a second job with the same key within the driver's deduplication window.  |
| `subject`  | CloudEvents `subject`, e.g. the id of the entity the job is about.             |

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-enqueue-options -->

```ts
await bus.enqueue(sendEmail, payload, { delayMs: 15 * 60_000, dedupKey: `reminder:${userId}` });
```

These throw at the call when the driver cannot honour them: a delay longer than its
`maxDelayMs`, a `dedupKey` on a driver without deduplication, a message larger than its
`maxMessageBytes` less 2 KiB (body and headers counted; the 2 KiB stay free for the headers a dead
letter gets).

Enqueueing declares the job's group, so a job sent before any worker has started waits for one.

### Preparing a message for a transaction

`bus.prepare(contract, payload, options)` validates the payload and builds the message (with
headers and trace context) without sending it. Drivers that can publish inside a database
transaction take this message. Publish middleware runs, and the job's topic and group are created
first, so the message reaches the workers whenever your transaction commits.

## Workers

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-worker -->

```ts
const worker = bus.work(
	sendEmail,
	async (payload, ctx) => {
		await mailer.send(payload, { signal: ctx.signal });
	},
	{ concurrency: 10, timeoutMs: 60_000 }
);
```

The worker starts consuming at once. `await worker.ready` when you need to know it is reading.

The handler gets the validated payload and a context:

| Field         | Meaning                                                              |
| ------------- | -------------------------------------------------------------------- |
| `id`          | Message id.                                                          |
| `attempt`     | 1 for the first delivery, then 2, 3...                               |
| `maxAttempts` | The worker's limit.                                                  |
| `headers`     | All message headers.                                                 |
| `event`       | The CloudEvents envelope: `id`, `source`, `type`, `time`, `subject`. |
| `signal`      | Aborts when `timeoutMs` or the time for shutdown runs out.           |

Returning settles the job. Throwing retries it; see
[Retries and dead letters](./retries-and-dead-letters.md). Everything a send or a worker can
throw is listed in [Errors](../reference/errors.md).

### Handlers in their own module

A handler written apart from `bus.work` takes its types from the contract: `PayloadOutput` is what
the worker receives (after the schema's defaults and transforms), `PayloadInput` what a producer
passes.

<!-- snippet: integration/stands/usage/app/types.ts#types-handler -->

```ts
import type { HandlerContext, PayloadInput, PayloadOutput } from 'broker-kit';

// What a worker receives: the schema's output.
export async function handleSendEmail(
	payload: PayloadOutput<typeof sendEmail>,
	ctx: HandlerContext
) {
	if (ctx.attempt > 1) console.log(`retrying ${ctx.id}`);
	await mailer.send(payload.to, payload.template);
}

// What a producer passes: the schema's input.
export function welcomeEmail(to: string): PayloadInput<typeof sendEmail> {
	return { to, template: 'welcome' };
}
```

<!-- snippet: integration/stands/usage/app/types.ts#types-wire -->

```ts
bus.work(sendEmail, handleSendEmail);
await bus.enqueue(sendEmail, welcomeEmail('ada@example.com'));
```

### Options

| Option        | Default                                                  | Meaning                                                                                                     |
| ------------- | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `concurrency` | 1                                                        | Handlers running at once (the driver's `maxInFlight`).                                                      |
| `maxAttempts` | 5                                                        | Deliveries per job, the first one included.                                                                 |
| `backoff`     | exponential, 1 s → 5 min                                 | Delay before a retry.                                                                                       |
| `timeoutMs`   | 30 000                                                   | Time for one delivery: schema, consume middleware and handler. Aborts `ctx.signal` and counts as a failure. |
| `leaseMs`     | `timeoutMs + 30 000`, at most the driver's `lease.maxMs` | How long the broker waits before giving the job to another worker.                                          |

When the driver can extend leases, the worker extends the lease every `leaseMs / 2` while the
handler runs, so a long handler does not lose its job. When it cannot, `leaseMs` must be longer
than `timeoutMs`; on a driver whose lease is the connection's (RabbitMQ), the broker's own limit,
`lease.maxMs`, must be. A `leaseMs` above the driver's limit, or a `timeoutMs` the lease cannot
cover, throws when the worker is created.

A timed-out handler is no longer awaited, but JavaScript cannot stop it: pass `ctx.signal` to
whatever it waits on.

## Shutting down

`await worker.close()` stops one worker; `await bus.close()` stops all of them and then closes the
driver. Both are graceful:

1. The worker stops taking new jobs. A job the broker handed over that has not started is released
   back to the queue at once.
2. Running handlers are awaited, up to `shutdownTimeoutMs` (a `createBus` option, 30 s by
   default).
3. Handlers still running after that get `ctx.signal` aborted and their jobs are released, so
   another worker picks them up.
4. The bus waits for the last acknowledgements and closes the driver, at most 5 s more. On a
   connection that went silent (a black-holed network, a load balancer that dropped its state)
   those can wait out several socket timeouts; `close()` returns at the deadline anyway, and the
   deliveries left unsettled come back after their lease, as after a crash.

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-shutdown -->

```ts
process.on('SIGTERM', () => void bus.close());
```

## Connection errors

A dropped broker connection does not stop a worker. When the driver's delivery stream fails or
ends while the worker is not closing, the worker reports the error and reconnects, waiting 100 ms
before the first retry, then twice as long each time up to 5 s. The wait goes back to 100 ms
once a delivery comes through. Jobs whose handlers are already running finish normally, and they
keep their `concurrency` slots, so the new stream never runs more handlers than allowed.

Each reconnect declares the worker's topic and group again (`ensure`), so a worker also recovers
from a broker that came back without its data: a Redis without persistence, a failover to an
empty replica, a `FLUSHALL`. On the sending side, a send that fails clears what the bus remembers
about its topic, and the next send declares the topic again. Only that first send fails
(Redis, NATS and RabbitMQ say the topic does not exist; on PostgreSQL a dropped table fails the
same way). What is lost without an error:

- **Events** published after that, until each subscriber has reconnected and declared its group
  again: the topic exists, the group does not, and an event without groups is dropped while
  `publish` resolves. A subscriber reconnects within its backoff (up to 5 s).
- **Jobs**, when the broker lost a queue but kept its exchange (RabbitMQ, a queue deleted by
  hand): `enqueue` resolves and the broker drops the job until the worker reconnects. When the
  whole topology is gone, the next `enqueue` declares the job's group, and jobs wait for the
  worker as usual.

Run brokers that hold queues with persistence, so that a restart does not lose the topology.

A driver that rides out a short outage on its own keeps the delivery stream alive, so the bus
`onError` hears nothing; the driver's own `onError` reports the lost connection instead:
`rabbitmq({ onError })`, `nats({ onError })` and `postgres({ onError })` (its `LISTEN`
connection), each `console.error` by default. On Redis every restart breaks the stream and reaches
the bus `onError`, and the node-redis client reports its connection errors to its own `error`
listener. Pass your logger to the bus and to the driver.

A settle call that fails (the broker did not take the acknowledgement or the retry) is reported
too, and the job is handed back with `release`. If that fails as well, the broker redelivers the
job once its lease expires or its connection closes, as it would after a crash. Either way the
job can run again: keep handlers idempotent. What is lost, doubled or delayed by each kind of
failure, and how fast work resumes, is in [Failure guarantees](../reference/failure-guarantees.md).

Errors are reported to the `onError` bus option, which defaults to `console.error`:

<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-on-error -->

```ts
const bus = createBus({
	driver,
	onError: (error, { topic, group, phase }) => logger.warn({ error, topic, group, phase })
});
```

`phase` is `start` (declaring the topology), `consume` (the delivery stream), `settle` or
`process` (the core could not handle a delivery, e.g. a backoff function returned an invalid
delay). `worker.done` resolves when the worker is closed. It rejects only if `onError` itself
throws, which stops the worker.

## Queue counters

`await bus.stats(sendEmail)` returns `{ waiting, inFlight, delayed }` for the job's group. A
driver leaves out what it cannot count: RabbitMQ reports `waiting` only, and NATS counts scheduled
messages in `delayed` but not delayed retries. Each driver page has a "Stats" or "Capabilities"
section. It throws when the driver does not report counters at all. Like `enqueue`, it declares
the job's group first, so counting works before anything was sent; `stats(event, group)` declares
nothing, since a declared group starts keeping every event published to it.
