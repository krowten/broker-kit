---
description: Run broker-kit on NATS JetStream with one stream per topic, durable pull consumers per group, server-side delays and deduplication.
---

# NATS JetStream driver

The NATS driver keeps every topic in its own JetStream stream and every consumer group in a durable
pull consumer. Delivery state, redelivery timers and attempt counters live on the server, so any
number of processes can share a group.

## Setup

```sh
npm install @nats-io/transport-node @nats-io/jetstream
```

<!-- snippet: integration/stands/usage/app/drivers/nats.ts#nats-setup -->

```ts
import { connect } from '@nats-io/transport-node';
import { nats } from 'broker-kit/nats';

const connection = await connect({ servers: 'nats://localhost:4222' });
const driver = nats({ connection });
```

You own the connection: the driver never closes it, and `driver.close()` only stops the consumers
the driver started. JetStream must be enabled on the server (`nats-server -js`).

**Required version: NATS Server 2.12 or newer.** Delayed messages rely on the Message Scheduler,
which first shipped in 2.12. `ensure` checks the server version from the connection and fails with a
clear message on an older one.

**Required clients: `@nats-io/transport-node` and `@nats-io/jetstream` 3.2 or newer, on the same
version.** Older clients drop the schedule of a message without an error, so a delayed message is
never delivered; mixing versions of the two packages fails at connect.

## Options

Every export of `broker-kit/nats` with its types is in the [API reference](../api/broker-kit/nats.md#natsoptions).

| Option          | Default         | Meaning                                                                                                                                                                                                                                                                                 |
| --------------- | --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `connection`    | required        | A connected `NatsConnection`.                                                                                                                                                                                                                                                           |
| `prefix`        | `bk`            | Prefix of stream names and subjects: up to 32 letters, digits, `_` and `-`, starting with a letter or digit. Use it to share one server safely.                                                                                                                                         |
| `dedupWindowMs` | `120000`        | Deduplication window (`duplicate_window` of the stream). `ensure` sets it on a topic's stream, an existing one included.                                                                                                                                                                |
| `onError`       | `console.error` | Gets a lost or stale connection and errors the server reports on it. The client reconnects by itself and consumers wait it out, so these never reach the bus `onError`; pass your logger to both.                                                                                       |
| `replicas`      | `1`             | Replicas of every stream, 1 to 5. With 3 or more, a publish is confirmed after a quorum stored it. The server checks it when `ensure` creates or updates a stream: on a single server, `replicas` above 1 fails the first send with `replicas > 1 not supported in non-clustered mode`. |

## What `ensure` creates

For a topic `orders.created` with a group `billing`:

- A stream `bk_orders_pcreated` with the subjects `bk.orders_pcreated`, `bk.orders_pcreated.g.*`
  (a message for one group, such as a requeued dead letter) and `bk.orders_pcreated.s.>`, retention `Interest`, `allow_msg_schedules` on (this flag cannot be
  turned off later), and `duplicate_window` set to `dedupWindowMs`.
  An existing stream gets this driver's `dedupWindowMs` and `replicas` too, so every service that
  uses a topic needs the same values for both. Otherwise each `ensure` (at startup and whenever a
  consumer reconnects) changes the stream back, and with `replicas` that moves data between nodes.
- A durable pull consumer `billing` on `bk.orders_pcreated`: explicit acks, `DeliverPolicy.New`,
  unlimited `MaxDeliver`, unlimited `MaxAckPending`, and `AckWait` equal to the `leaseMs` of the
  latest subscription.
- A consumer `_sched` on `bk.orders_pcreated.s.>`. Nothing ever reads it (see Delays).
- The dead-letter topic `orders.created.billing.dlq` as an ordinary topic: its own stream and a
  consumer for the group `dlq`.

Names are escaped, because stream and consumer names cannot contain dots: `.` becomes `_p` and `_`
becomes `_u`, so different topics never map to the same name. A name that would get too long is
shortened and given a hash suffix.

`Interest` retention is what makes groups independent: a message is removed once every consumer
that matches its subject has acknowledged it. `WorkQueue` retention would delete it on the first
acknowledgement and allows only one consumer per subject. A group created after a message was
published does not see it (`DeliverPolicy.New`), and a message published to a topic with no groups
is dropped by the server on arrival.

Each group also has its own subject, `<subject>.g.<group>`, which the stream covers and the group's
consumer filters next to the topic subject. A message with `group` set is published to that subject,
so only that group receives it. For a group that does not exist no consumer matches, and the server
drops the message on arrival.

## Delivery

- `attempt` is the JetStream delivery count of the message for that consumer. It grows on every
  redelivery: `retry`, `release`, an expired lease, a crashed consumer.
- `retry(delayMs)` is `nak(delayMs)`. Only the consumer of that group is affected. The message
  stays "ack pending" on the server while it waits, and a delayed redelivery is not cut short by
  `AckWait`.
- `release()` is a `nak` without a delay; aborting the `consume` signal releases every unsettled
  delivery the same way.
- `extend()` sends `working()`, which restarts `AckWait`.
- `deadLetter(headers)` publishes the message to the dead-letter topic and then acknowledges it. A
  crash between the two steps leaves a copy in both places. When publishing outlasts the lease, the
  message is not acknowledged: it is redelivered and dead-lettered again, and the stream drops the
  second letter as a duplicate within `dedupWindowMs`. A message another client sent so close to
  `max_payload` that the dead-letter headers do not fit loses `bk-dead-letter-error` first, then
  the other `bk-dead-letter-*` headers, and at the very limit the `Nats-Msg-Id` that drops a second
  letter, instead of failing.
- `maxInFlight` is enforced by the driver: each pull asks for no more messages than there are free
  slots. The server-side `MaxAckPending` is unlimited, because a retry waiting out its delay counts
  towards it and would otherwise use up slots.
- Unsettled deliveries after `close()` come back after `AckWait`, like those of a crashed process.

### Late settles

JetStream accepts an `ack` for an older delivery of the same message, and it removes the copy that
was redelivered in the meantime. To keep the contract, the driver tracks each delivery's lease on
its own clock (shortened by 10 % of `leaseMs`, at most 250 ms, to cover network delay) and ignores
`ack`, `retry`, `deadLetter` and `release` after it ran out. The message is then redelivered by the
server, so a handler that overruns its lease processes the message twice. Call `extend()` for long
jobs. A `nak` or `working` for an older delivery is ignored by the server itself.

## Dead connections

The client notices that a connection went silent (a NAT gateway or load balancer that dropped its
state, a pulled cable) only by its pings: by default one every 2 minutes, and the connection counts
as stale after 2 unanswered ones. Until then the driver's pull requests and acknowledgements go into
the dead connection and time out, and the worker handles nothing. A long-running worker should ping
more often, and keep reconnecting:

<!-- snippet: integration/stands/usage/app/drivers/nats.ts#nats-connect-ping -->

```ts
const connection = await connect({
	servers: 'nats://localhost:4222',
	// Ping every 10 s: after two unanswered pings a silent connection is dropped and reconnected.
	pingInterval: 10_000,
	maxPingOut: 2,
	// A worker keeps trying; the default gives up after 10 attempts.
	maxReconnectAttempts: -1
});
const driver = nats({ connection });
```

In the integration stand a worker was cut off from the server for 90 s, and the connection that
was open stayed black-holed afterwards. With a 10 s ping interval the client reconnected during the
outage and work resumed within a second of the network coming back. With the defaults the worker
was still stuck 90 s after the network returned. A partition that heals without losing the
connection recovers either way.

A process that starts while the server is down fails at `connect` unless it passes
`waitOnFirstConnect: true`. With it, `connect` waits until the server answers and keeps trying
meanwhile, without an error anywhere: the driver and the bus only exist once it returns. In the
integration stand a worker and a producer started 20 s before the server and handled everything once
it came up.

A restart of a few seconds reaches the driver's `onError` as a lost connection and fails nothing
else, but a delivery that was on its way to the
worker when the server went down is not handed out again until its lease (`AckWait`, the
subscription's `leaseMs`) runs out: up to `timeoutMs` + 30 s with the defaults. Nothing is lost;
those messages are late, with one attempt more.

## Delays

A message with `notBefore` is published to a schedule subject (`<subject>.s.<random id>`) with the
header `Nats-Schedule: @at <time>` and a target of the topic's subject. At the given time the server
publishes the message to the topic, so every group that exists then receives it, and removes the
schedule. Two caveats:

- Under `Interest` retention a message nobody is interested in is dropped as soon as it is stored,
  and a schedule is such a message. The internal `_sched` consumer exists only to keep schedules in
  the stream until they fire. It is never read, and it is why `stats().delayed` is the number of
  schedules waiting.
- A group created after the schedule was written but before it fires does receive the message.

`maxDelayMs` is 7 days for both `notBefore` and `retry`. A delayed `retry` is a server-side redelivery timer, not a stored
message. It survives a restart of a single server, with one catch: the server writes the times of
pending deliveries to disk in whole seconds, so after a restart a retry still waiting out its delay
may come up to 1 s early, and a lease may end up to 1 s sooner. In the integration stand, 60 to 70
retries waiting out their delay through a restart all arrived with their attempt numbers intact; in
some runs part of them came 0.2 to 0.7 s early. It also
survives a leader change in a three-node cluster with `replicas: 3`: when the node that led the
group's consumer was killed, the 70 retries waiting out their delay all arrived, none early, though
some came up to 3.3 s late. Killing the stream's leader delayed nothing. A schedule, being a stored
message, survives either: 30 schedules due after the stream leader was killed all fired on time.

## Deduplication

Every message is published with `Nats-Msg-Id`: `k:<dedupKey>` when the message has a `dedupKey`,
`i:<message id>` otherwise. The two prefixes keep a key from ever matching a message id. Within the
window the stream drops a second message with the same value, also inside one `publish` batch, and
a repeated `publish` of the same message (for example a retry after a timeout) is harmless. The
window is `dedupWindowMs` and is a property of the stream, so it applies to scheduled messages too.

Publishing again, within the window, a message with an id the topic has already seen (a dead
letter moved back by hand, for example) is dropped. Give such a message a new id.

## Headers and CloudEvents

Headers are NATS message headers, one to one, apart from the CloudEvents encoding described below. Names are
lowercase, as the driver contract requires; NATS treats header names as case-insensitive and the
driver lowercases the names it reads.

The driver adds and removes nothing the caller can see. Headers whose name starts with `nats-` are
reserved for the server (`Nats-Msg-Id`, `Nats-Schedule`, ...): `publish` rejects them and
deliveries never show them. `publish` also rejects `x-broker-kit-id` and `ce-datacontenttype`, which
the driver writes itself, in any letter case. The id of a message is read from `ce-id`; when a message's `ce-id`
differs from its id, the driver stores the id in an `x-broker-kit-id` header and strips it again.

The driver follows the [CloudEvents NATS protocol binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md),
binary mode: every attribute and extension is a header named `ce-<attribute>` and the data is the
message body. Two things differ from what your code sees:

- The content type travels as `ce-datacontenttype`; your code sees and sets it as `content-type`.
  A plain `content-type` header from a publisher that does not follow the binding is still accepted.
- The values of `ce-*` headers are percent-encoded on the wire (space, `"`, `%` and everything
  outside printable ASCII, as UTF-8 bytes `%XX`), and decoded again when read. Other headers
  (`traceparent`, `tracestate`, `bk-*`) go as given.

So a CloudEvents SDK reads broker-kit's messages and broker-kit reads what an SDK writes, with no
header added on either side. See [Other languages](../guides/other-languages.md#nats-the-cloudevents-nats-binding).

An [AsyncAPI document](../guides/asyncapi.md#broker-addresses-and-bindings) generated with this
driver gives every topic's subject and stream and every group's consumer name, escaping and hashing
done.

## Capabilities

| Capability        | Value                                                                               |
| ----------------- | ----------------------------------------------------------------------------------- |
| `maxDelayMs`      | 7 days                                                                              |
| `lease.kind`      | `timer` (`AckWait`)                                                                 |
| `lease.maxMs`     | 12 hours; the server accepts more, this bounds how long a lost message stays stuck  |
| `lease.extend`    | `true` (`working()`)                                                                |
| `dedup`           | `{ windowMs: dedupWindowMs }`                                                       |
| `confirm`         | `durable`: `publish` awaits the PubAck of every message                             |
| `maxMessageBytes` | The server's `max_payload` from the connection (1 MiB by default), headers included |

`confirm: 'durable'` means the stream stored the message and, with `replicas: 3`, a quorum did. A
single replica with the default file `sync_interval` may lose the last writes on a power failure.
A `publish` batch is not atomic: messages are sent concurrently and the first failure rejects the
call while the others may already be stored.

## Stats

`stats(topic, group)` is read from the consumer info:

- `waiting` is `num_pending`, the messages not delivered to the group yet.
- `inFlight` is `num_ack_pending`. It includes retries waiting out their delay and messages the
  server has sent to a consumer that has not handed them out yet.
- `delayed` is the number of schedules waiting on the topic. It is the same for every group of the
  topic and does not include delayed retries.

## Limits

- Topic and group names follow `assertName`; the stream name is at most 255 characters.
- A server allows 1000 consumers per stream by default (2.15): one per group plus `_sched`.
- The last `consume` call of a group sets its `AckWait`; subscriptions of one group should use the
  same `leaseMs`. `requeue` leaves the `AckWait` of the dead-letter group as it is.
- Deleting a stream or consumer by hand loses the messages in it. A consumer that is missing makes
  `consume` throw until `ensure` runs again.
- A group that nobody reads keeps every message published after it was created.
