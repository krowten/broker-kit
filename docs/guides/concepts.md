---
description: The vocabulary of broker-kit - topics, groups, jobs, events, deliveries, attempts, leases, settle outcomes and driver capabilities.
---

# Concepts

A short glossary of what the rest of the documentation assumes.

## Topic and group

A **topic** is a named stream of messages. A **group** is a named set of consumers that share the
work on one topic: every group receives every message, and within a group one consumer handles
each message. Names use lowercase letters, digits, `.`, `_` and `-`, up to 100 characters; group
names have no `.`, so that a dead-letter topic `<topic>.<group>.dlq` names exactly one group, and a
topic may not end in `.dlq`.

```
                     +--> group "billing" --> consumer A | consumer B   (one of them)
publish --> topic ---+
                     +--> group "mail"    --> consumer C
```

A group only receives messages published after it was created. Retries, dead letters and counters
are kept per group.

## Job and event

Both are messages on a topic; they differ in who receives them.

|          | Job                           | Event                              |
| -------- | ----------------------------- | ---------------------------------- |
| Contract | `defineJob({ name, schema })` | `defineEvent({ type, schema })`    |
| Send     | `bus.enqueue`                 | `bus.publish`                      |
| Consume  | `bus.work`                    | `bus.subscribe(event, group, ...)` |
| Groups   | One, `JOB_GROUP` (`default`)  | One per subscribing service        |
| Meaning  | "Do this once"                | "This happened", for any who care  |

See [Jobs](./jobs.md) and [Events](./events.md).

## Delivery, attempt and lease

A **delivery** is one hand-over of a message to one consumer of a group. The **attempt** is the
delivery number for that message in that group: 1 for the first, then 2, 3 and so on. It grows on
every redelivery, whatever the reason: a retry, a release, an expired lease or a crashed consumer.
A message moved to a dead-letter topic starts again at 1 there.

A **lease** is the time a consumer has to settle a delivery. While it runs, the broker does not
give the message to anyone else. If the consumer neither settles nor extends it in time, the
message is delivered again. A lease is one of two kinds, depending on the broker:

- `timer`: the delivery comes back after `leaseMs` (PostgreSQL, NATS, Redis, memory);
- `connection`: it comes back when the consumer's connection or channel goes away, or when the
  broker's own consumer timeout fires (RabbitMQ).

Where the driver supports it, a worker extends the lease while the handler runs.

## Settle outcomes

Every delivery ends with exactly one of four outcomes. A second call is ignored, and a call after
the lease was lost does nothing to the new copy.

| Outcome      | Triggered by                                                  | Effect                                           |
| ------------ | ------------------------------------------------------------- | ------------------------------------------------ |
| `ack`        | The handler returned.                                         | Done; the group never sees the message again.    |
| `retry`      | The handler threw, attempts are left.                         | Delivered to this group again after the backoff. |
| `deadLetter` | Attempts used up, `NonRetryableError`, or an invalid message. | Moved to the group's dead-letter topic.          |
| `release`    | Shutdown, or a failure to settle.                             | Back to the group at once, with `attempt + 1`.   |

```
delivered --> handler returns ---------------------------> ack
          \-> handler throws --> attempts left? --yes----> retry (after backoff) --> delivered
                              \-> no / NonRetryableError -> dead letter
          \-> shutdown, settle failed ---------------------> release --> delivered
```

Details and headers: [Retries and dead letters](./retries-and-dead-letters.md).

## At-least-once delivery

broker-kit delivers every message at least once, on every driver. A handler can run more than once
for one message: a lease expired while it was still working, the process crashed after the side
effect but before the acknowledgement, or a settle call failed. Write handlers so that a second run
is harmless: key writes on the message id (`ctx.id`) or a business key, use upserts, or check
before acting. `dedupKey` removes duplicates at publish time only, within the driver's window; it
does not make handlers idempotent.

## Dead-letter topics

Each group has its own dead-letter topic, `<topic>.<group>.dlq`, read by the reserved group `dlq`.
A dead letter keeps the original body and headers and adds the reason and the last error. You read
it with `bus.deadLetters(...)` and can requeue it to the group that failed it (see
[Retries and dead letters](./retries-and-dead-letters.md)).

## Capabilities and the fail-fast rule

Each driver declares what its backend can do: the longest delay, the longest lease, whether it can
extend a lease, the deduplication window, whether `publish` waits for durable storage, the largest
message. They are listed in the [driver overview](../drivers/overview.md).

broker-kit never degrades silently. When an option does not fit the driver, the call throws
instead of doing something else:

- `enqueue` and `publish`: a delay beyond `maxDelayMs`, a `dedupKey` on a driver without
  deduplication, a message above `maxMessageBytes`;
- creating a worker or subscriber: `leaseMs` above `lease.maxMs`, a lease not longer than
  `timeoutMs` on a driver that cannot extend leases (`leaseMs` for a timer lease, `lease.maxMs`
  for a connection lease such as RabbitMQ's consumer timeout), a backoff that can ask for a delay
  beyond `maxDelayMs`;
- `bus.stats` on a driver that reports no counters.
