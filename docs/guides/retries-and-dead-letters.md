---
description: How failures are retried with backoff, when a message is dead-lettered, and how to read or requeue dead letters.
---

# Retries and dead letters

## What happens to a delivery

| Outcome                                                   | Result                                                                                |
| --------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| The handler returns                                       | Acknowledged, done.                                                                   |
| The handler throws, `attempt < maxAttempts`               | Retried after `backoff(attempt)`.                                                     |
| The handler throws, `attempt >= maxAttempts`              | Dead-lettered, reason `max-attempts`.                                                 |
| The handler throws `NonRetryableError`                    | Dead-lettered, reason `non-retryable`.                                                |
| The handler times out (`timeoutMs`)                       | Counts as a throw.                                                                    |
| Invalid envelope, unparsable body, or schema check failed | Dead-lettered, reason `invalid-message`. No retries: the message will not get better. |
| `attempt > maxAttempts` before the handler runs           | Dead-lettered, reason `max-attempts`. The handler is not called.                      |

The last row is about poison messages. `attempt` counts every delivery, also the ones that never
finished because the process crashed. A message that kills the process each time it is handled
would otherwise be redelivered forever; once it has used up its attempts it goes straight to the
dead-letter topic.

Throw `NonRetryableError` for failures a retry cannot fix:

<!-- snippet: integration/stands/usage/app/retries.ts#retries-non-retryable -->

```ts
import { NonRetryableError } from 'broker-kit';

bus.work(chargeCard, async (payload) => {
	const result = await payments.charge(payload);
	if (result.declined) throw new NonRetryableError(`Card declined: ${result.code}`);
});
```

Consume middleware runs around the handler, so a middleware that throws counts as a handler
failure.

## Backoff

The default is exponential with full jitter: the delay before retry `n` is a random value between
0 and `min(5 min, 1 s × 2^(n−1))`. Tune it with an object, or pass a function:

<!-- snippet: integration/stands/usage/app/retries.ts#retries-backoff -->

```ts
bus.work(job, handler, { backoff: { baseMs: 500, factor: 3, maxMs: 60_000, jitter: true } });
bus.work(job, handler, { backoff: (attempt) => attempt * 10_000 });
```

When the worker is created, every delay it can ask for (attempts `1` to `maxAttempts − 1`) is
checked against the driver's `maxDelayMs`, and creating the worker throws if one is too long. A
function is checked by calling it once per attempt. If a randomised function later returns a
delay above the limit, the error goes to the bus `onError` handler and the message is released
(see "Connection errors" in [Jobs](./jobs.md)).

## Dead-letter topics

Every group has its own dead-letter topic, `<topic>.<group>.dlq` (`deadLetterTopic(topic, group)`),
read by the group `dlq`. A dead letter keeps the original body and headers and gets these:

| Header                    | Value                                                |
| ------------------------- | ---------------------------------------------------- |
| `bk-dead-letter-reason`   | `invalid-message`, `non-retryable` or `max-attempts` |
| `bk-dead-letter-error`    | The error message on one line, cut to 1 KiB          |
| `bk-dead-letter-attempts` | The attempt that failed                              |
| `bk-dead-letter-group`    | The group the message failed in                      |
| `bk-dead-letter-at`       | When, RFC 3339                                       |

### Reading dead letters

`DeadLetters` and `DeadLetter` are typed in the [API reference](../api/broker-kit.md#deadletters-1).

<!-- snippet: integration/stands/usage/app/retries.ts#retries-consume -->

```ts
bus.deadLetters(sendEmail).consume(async (letter) => {
	await alerts.notify(`email.send failed: ${letter.reason}: ${letter.error}`);
});

bus.deadLetters(orderPlaced, 'billing').consume(handler); // events: name the group
```

A dead letter is not decoded or validated (its payload may be the reason it is there). The handler
gets `{ id, headers, body, reason, error, attempts, group, at }`; parse `body` yourself. A failing
dead-letter handler is retried with backoff for as long as it fails, since there is no further
topic to move the message to; `maxAttempts` only caps how far the backoff grows.

`bus.deadLetters(contract, group).stats()` returns the dead-letter topic's counters, for a
dashboard or an alert, on drivers that report stats.

### Requeueing

After fixing the cause, send dead letters back to the group that failed them:

<!-- snippet: integration/stands/usage/app/retries.ts#retries-requeue -->

```ts
const jobs = await bus.deadLetters(sendEmail).requeue({ limit: 100 });
const events = await bus.deadLetters(orderPlaced, 'billing').requeue();
```

Each dead letter is published again as a new message, to that one group only: a new `ce-id`, the
original id in `bk-requeued-from`, the `bk-dead-letter-*` headers removed, attempts starting at 1.
Other groups of an event do not get it a second time. Then it is removed from the dead-letter topic.
Requeue stops at `limit`, after as many letters as the topic held when it started (waiting, in
flight and delayed, on drivers with `stats`), or when nothing arrives for a second. So a letter
that fails again while requeue runs is not moved twice, and a letter a running dead-letter
consumer holds is left to it. Pass `onLetter` to see each dead letter as it goes back, with its
reason and last error:

<!-- snippet: integration/stands/usage/app/retries.ts#retries-requeue-report -->

```ts
await bus.deadLetters(sendEmail).requeue({
	onLetter: (letter) => console.log(letter.id, letter.reason, letter.error)
});
```

This is the redrive that SQS, MassTransit and NServiceBus offer: the message goes back to the
consumer whose handling failed, not to the whole topic.

Neither the dead-letter reader nor `requeue` runs middleware: a dead letter is moved as it is,
headers included, so a consume middleware never sees one and a publish middleware does not stamp a
requeued message again. `requeue` makes no producer span and does not count in
`messaging.client.sent.messages`; the reader's handler runs in a consumer span like any other.
