---
description: Every error broker-kit can throw or report, when it happens, what it looks like, and how to handle it - on send, when a consumer starts, while it runs, and inside a handler.
---

# Errors

broker-kit fails early and loudly: a wrong option or an impossible delay throws where you wrote
it, before anything reaches the broker. Once a consumer runs, nothing is thrown at you any more:
failed handlers are retried or dead-lettered, and broker trouble goes to the bus `onError`.

## Error classes

All four are exported from `broker-kit`. Check them with `instanceof`, or by `error.name` when the
error may come from another copy of the package.

| Class                 | Who throws it                   | What it means                                                                                                                                          |
| --------------------- | ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValidationError`     | `enqueue`, `publish`, `prepare` | The payload failed the contract's schema. `issues` holds the schema library's issues, each with `message` and an optional `path`. Nothing was sent.    |
| `NonRetryableError`   | You, in a handler               | The failure will not go away: the message is dead-lettered at once, reason `non-retryable`.                                                            |
| `HandlerTimeoutError` | The bus, on `ctx.signal`        | Schema validation, consume middleware and the handler together ran past `timeoutMs`. The attempt counts as failed.                                     |
| `InvalidMessageError` | The bus, on a received message  | A required `ce-*` header is missing or wrong, or the body is not JSON. The message is dead-lettered, reason `invalid-message`; the handler never runs. |

A received payload that fails the schema is dead-lettered with reason `invalid-message` too. The
handler never sees an invalid payload.

`InvalidMessageError` never reaches your code as an object: the bus catches it and dead-letters the
message. You see it as the dead letter's `error` text and as `error.type` on the consumer span.
`HandlerTimeoutError` reaches you as `ctx.signal.reason` while the handler still runs, and as the
rejection of `next()` in consume middleware.

## When sending

`enqueue`, `publish` and `prepare` reject before the message reaches the broker when:

| Error             | Message starts with                                    | Cause                                                                                                                                          |
| ----------------- | ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValidationError` | `Invalid payload for "<topic>"`                        | The payload failed the schema; the message lists each issue as `path: message`.                                                                |
| `TypeError`       | `The payload is not JSON-serializable`                 | The schema's output cannot become JSON (a `BigInt`, a cycle).                                                                                  |
| `TypeError`       | `Pass either delayMs or at, not both`                  | Both options given.                                                                                                                            |
| `RangeError`      | `delayMs must be a finite number >= 0`                 | A negative or non-finite `delayMs`.                                                                                                            |
| `RangeError`      | `Invalid delivery time`                                | `at` is an invalid `Date` or not a number.                                                                                                     |
| `RangeError`      | `A delay of … ms is longer than the … driver supports` | The delay is above the driver's `maxDelayMs` (see each driver's Capabilities).                                                                 |
| `TypeError`       | `subject must be a non-empty string`                   | A `subject` or `dedupKey` (`dedupKey must be …`) that is empty, spans lines, or starts or ends with a space.                                   |
| `TypeError`       | `Invalid header name` / `Invalid value of header`      | A publish middleware set a header some driver would refuse or change: see [Message format](./message-format.md).                               |
| `Error`           | `The … driver does not deduplicate messages`           | `dedupKey` on a driver without deduplication.                                                                                                  |
| `RangeError`      | `The message is … bytes`                               | Body plus headers above the driver's `maxMessageBytes` less 2 KiB, which stay free for the headers of a dead letter.                           |
| `Error`           | `The bus is closed`                                    | A send after `bus.close()`.                                                                                                                    |
| `TypeError`       | `entryFormat.encode gave no fields for message …`      | Redis only: the driver's [`entryFormat`](../drivers/redis.md#entry-format) returned no fields. Anything `encode` throws is passed on as it is. |
| `Error`           | `A publish middleware did not call next()`             | `prepare` only: a middleware skipped the send, so there is no message to return.                                                               |

Anything else comes from the driver: the broker is unreachable, refused the message or did not
confirm it in time. The message may or may not have been stored, so a retry can send it twice;
pass a `dedupKey` where a duplicate matters.

A form that sends a job turns a `ValidationError` into a response:

<!-- snippet: integration/stands/usage/app/errors.ts#errors-validation -->

```ts
import { ValidationError } from 'broker-kit';

export async function signUp(form: { email: string }) {
	try {
		await bus.enqueue(sendWelcome, { to: form.email });
		return { status: 202 };
	} catch (error) {
		if (error instanceof ValidationError) {
			return { status: 400, errors: error.issues.map((issue) => issue.message) };
		}
		throw error;
	}
}
```

## When a consumer starts

`work`, `subscribe` and `deadLetters(...).consume` throw synchronously on options that can never
work, so a misconfigured worker fails at deploy time rather than on its first message:

| Error        | Cause                                                                                                              |
| ------------ | ------------------------------------------------------------------------------------------------------------------ |
| `RangeError` | `concurrency` or `maxAttempts` is not an integer of at least 1; `timeoutMs` or `leaseMs` is not a positive number. |
| `RangeError` | `leaseMs` is above the driver's `lease.maxMs`.                                                                     |
| `RangeError` | `leaseMs` is not longer than `timeoutMs` on a driver that cannot extend a timer lease.                             |
| `RangeError` | `timeoutMs` is not shorter than `lease.maxMs` on a driver with a connection lease (RabbitMQ: `consumerTimeoutMs`). |
| `RangeError` | A retry delay the `backoff` can produce (attempts 1 to `maxAttempts − 1`) is above the driver's `maxDelayMs`.      |
| `TypeError`  | The group name is not lowercase letters, digits, `_` and `-`, or it is `dlq`, which is reserved for dead letters.  |
| `TypeError`  | `deadLetters(event)` without a group: events need one.                                                             |
| `Error`      | `The bus is closed`: the bus was closed before.                                                                    |

`bus.stats(contract, group)` rejects with the same `TypeError`s for its group, and with
`The … driver does not report queue stats` on a driver without counters.

Other mistakes throw where they are made:

| Where                      | Error        | Cause                                                                                                                                               |
| -------------------------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `defineJob`, `defineEvent` | `TypeError`  | The name is not lowercase letters, digits, `.`, `_` and `-`, is over 100 characters, or ends in `.dlq`.                                             |
| `createBus`                | `TypeError`  | An empty `source`.                                                                                                                                  |
| `createBus`                | `RangeError` | `shutdownTimeoutMs` is not a number of ms from 0 to 2 147 483 647 (the longest a timer holds); the same bound applies to `timeoutMs` and `leaseMs`. |
| `requeue`                  | `RangeError` | `limit` is not a whole number of at least 0.                                                                                                        |
| A middleware               | `Error`      | It called `next()` twice: the message would be sent, or the handler run, twice.                                                                     |

The driver functions check their own options when you call them and throw a `TypeError` or
`RangeError` naming the option: `postgres` its `schema`, `pollIntervalMs` and `dedupWindowMs` (and a
`pg` pool of `max: 1` while `notify` is on),
`rabbitmq` its `prefix`, `consumerTimeoutMs`, `publishTimeoutMs` and `prefetch`, `nats` its
`prefix`, `replicas` and `dedupWindowMs`, `redis` its `prefix`, `pollIntervalMs` and
`dedupWindowMs`, `memory` its `dedupWindowMs`. A duration must be a whole number of ms from 1 to
2147483647, the longest a timer waits
(`pollIntervalMs must be a whole number of ms above 0 and up to 2147483647, got 0`). Each driver
page lists its options.

`consumer.ready` rejects with `The consumer of <topic>/<group> was closed before it started` when
it is closed before it was reading, or when `onError` throws before then (see [While consumers
run](#while-consumers-run)). Nothing else rejects it.

## While consumers run

A running consumer never throws. What can go wrong goes one of two ways:

- **The handler fails** (throws, or times out): the message is retried with backoff, then
  dead-lettered. See [Retries and dead letters](../guides/retries-and-dead-letters.md).
- **The broker or the driver fails:** the error goes to the bus `onError` option
  (`console.error` by default) with `{ topic, group, phase }`, and the consumer carries on. See
  [Connection errors](../guides/jobs.md#connection-errors).
- **A driver's own background work fails** (on PostgreSQL the `LISTEN` connection and the
  periodic cleanup queries, on RabbitMQ a lost connection or a consumer that cannot connect, on
  NATS the connection's status changes): the error goes to the driver's `onError` option,
  `console.error` by default, not to the bus `onError`. Consumers carry on meanwhile.

| `phase`   | What failed                                                                | What the consumer does                                                |
| --------- | -------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `start`   | Declaring the topic and group.                                             | Tries again with backoff.                                             |
| `consume` | The driver's delivery stream failed or ended.                              | Reconnects: 100 ms, doubling up to 5 s, back to 100 ms on a delivery. |
| `settle`  | `ack`, `retry`, `deadLetter` or `release` threw.                           | Releases the message; the broker redelivers it otherwise.             |
| `process` | The core could not handle a delivery, e.g. `backoff` returned a bad delay. | Releases the message.                                                 |

`consumer.done` resolves when the consumer is closed and rejects only when `onError` itself
throws, which stops that consumer. An `onError` that throws before the consumer started reading
also rejects `consumer.ready`, with `The consumer of <topic>/<group> was closed before it started`. An `onError` that throws on purpose is how to make a process
exit on broker trouble.

## Inside a handler

`ctx.signal` aborts when the delivery runs past `timeoutMs` (its reason is a
`HandlerTimeoutError`) and when shutdown runs out of time (its reason is a plain `Error` with the
message `The consumer is shutting down`; check `error instanceof HandlerTimeoutError` to tell the
two apart). JavaScript cannot stop a function from
outside, so pass the signal to whatever the handler waits on:

<!-- snippet: integration/stands/usage/app/errors.ts#errors-timeout -->

```ts
bus.work(
	renderReport,
	async ({ id }, ctx) => {
		await reports.render(id, { signal: ctx.signal });
	},
	{ timeoutMs: 50, maxAttempts: 1 }
);
```

The dead letter of a timed-out job has reason `max-attempts` and the error
`Handling timed out after 50 ms`. A failed attempt keeps only the error's message, cut to
1 KiB, in `bk-dead-letter-error`; log the stack in the handler or in a consume middleware if you
need it.

## Driver errors you may see

| Message                                                | Meaning                                                                    |
| ------------------------------------------------------ | -------------------------------------------------------------------------- |
| `<driver> driver is closed`                            | A call after `driver.close()` (or `bus.close()`, which closes the driver). |
| `Group "…" of topic "…" does not exist: call ensure()` | A driver used directly without `ensure`. The bus always ensures first.     |
| `The … driver does not report queue stats`             | `stats()` on a driver without counters. Every built-in driver has them.    |
| `Header "…" is reserved by the NATS driver`            | A middleware set a header the NATS driver uses itself.                     |
| `Message …: content-type must be printable ASCII`      | RabbitMQ: the `content-type` header has other characters.                  |

After a broker lost its data (see [Connection errors](../guides/jobs.md#connection-errors)), the
first send and the consumers report the missing topology, then recover:

| Where    | Message                                                                                                                                                                                                    |
| -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Send     | Redis: `Publishing to topic "…" failed: its stream does not exist (was it created with ensure(), or did the server lose its data?)`                                                                        |
| Send     | NATS: `Publishing to topic "…" failed (no stream takes it: was the topic created with ensure()?): jetstream is not enabled`; the last part is the client's wording for "no stream listens on this subject" |
| Send     | RabbitMQ: `Exchange "…" does not exist: call ensure()`                                                                                                                                                     |
| Consumer | `Group "…" of topic "…" does not exist: call ensure()` (phase `consume`), followed by a reconnect that declares it again                                                                                   |
| Consumer | RabbitMQ: `RabbitMQ POST /bindings: 400 no exchange '…'` (phase `start`)                                                                                                                                   |
| Consumer | Redis: `NOGROUP No such key …` (phases `consume`, `settle`); `LOADING Redis is loading the dataset in memory` (phase `start`, while it restarts)                                                           |
| Consumer | NATS: `no responders` (phases `consume`, `settle`)                                                                                                                                                         |

Connection problems are each client library's own errors (`pg`, `rhea`, `@nats-io/*`, `redis`).
The "Dead connections" section of each driver page lists the client settings that turn a silent
dead connection into an error the consumer can recover from.

## When the broker is unreachable

`enqueue` and `publish` reject while the broker is down or restarting. Whether the message was
stored depends on how far the send got. "No" means sending again is safe; "maybe" means the
broker may have it, and sending again can deliver it twice unless it has a `dedupKey` (on a
driver that deduplicates). [Failure guarantees](./failure-guarantees.md) says what a failed send
promises and how long it can take. Observed with a broker restart in the integration stand:

| Driver     | Typical error                                                                                                                                 | Stored?                                       |
| ---------- | --------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| PostgreSQL | `pg` errors: `connect ECONNREFUSED`, `Connection terminated unexpectedly`                                                                     | No, unless the connection broke during commit |
| PostgreSQL | `cannot execute … in a read-only transaction` (SQLSTATE `25006`): a standby not promoted yet, see [Failover](../drivers/postgres.md#failover) | No                                            |
| RabbitMQ   | `Could not open the RabbitMQ connection`, at once                                                                                             | No                                            |
| RabbitMQ   | `the RabbitMQ connection was lost before the confirmation`                                                                                    | Maybe                                         |
| RabbitMQ   | `RabbitMQ did not confirm the message within … ms`, after `publishTimeoutMs` (a resource alarm)                                               | Maybe                                         |
| NATS       | `Publishing to topic "…" failed (the server may have stored it all the same …): timeout`, after about 5 s                                     | Maybe                                         |
| Redis      | `Socket closed unexpectedly` while the command was in flight                                                                                  | Maybe                                         |
| Redis      | `connect ECONNREFUSED`, `CLUSTERDOWN The cluster is down`                                                                                     | No                                            |

A RabbitMQ send fails within a millisecond while the broker is down, so a retry loop needs a
delay of its own. Under a resource alarm the declarations of `ensure` wait the same
`publishTimeoutMs` and fail with `RabbitMQ did not answer PUT /queues/… within … ms`; a consumer
that starts then reports it to `onError` with phase `start` and tries again. After the broker comes back without its data, the first send fails and the next
one declares the topic again; see [Connection errors](../guides/jobs.md#connection-errors).
