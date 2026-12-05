---
description: Run broker-kit on RabbitMQ 4.4+ quorum queues over AMQP 1.0 with rhea, with native delays, broker-side retries and dead letters, and the CloudEvents AMQP binding on the wire.
---

# RabbitMQ driver

The RabbitMQ driver talks AMQP 1.0, the protocol RabbitMQ 4 speaks natively, through
[rhea](https://github.com/amqp/rhea). Every group gets its own durable quorum queue, so groups retry
and dead-letter independently. Delays, retries and dead letters are done by the broker itself: each
settle is a single AMQP disposition, nothing is republished, and no plugin or extra queue is needed.

## Requirements

- **RabbitMQ 4.4 or newer**, with quorum queues. The driver relies on delayed delivery with
  `x-opt-delivery-time` (on publish and on the `modified` outcome), the `x-acquired-count`
  annotation, the `modified` outcome with annotations, at-least-once dead-lettering and the AMQP 1.0
  management node (HTTP over AMQP, v2 addresses).
- The old `rabbitmq_delayed_message_exchange` plugin is not used.
- `rhea` 3.0.5 or newer, installed by you. It is an optional peer dependency of `broker-kit`.
  Earlier versions encode the annotations of the `modified` outcome with string keys, and RabbitMQ
  ignores them: retry delays and dead letters would not work.

## Setup

```sh
npm install rhea
```

<!-- snippet: integration/stands/usage/app/drivers/rabbitmq.ts#rabbitmq-setup -->

```ts
import rhea from 'rhea';
import { rabbitmq } from 'broker-kit/rabbitmq';

const driver = rabbitmq({
	connect: () =>
		rhea.connect({
			host: 'localhost',
			port: 5672,
			username: 'user',
			password: 'password',
			// rhea drops a connection on which nothing arrived for twice this long (20 s).
			idle_time_out: 10_000
		}),
	prefix: 'myapp'
});
```

rhea is a CommonJS package: import its default export. `rhea.connect` uses rhea's default
container; `rhea.create_container().connect(...)` works the same.

### Options

Every export of `broker-kit/rabbitmq` with its types is in the [API reference](../api/broker-kit/rabbitmq.md#rabbitmqoptions).

| Option              | Default           | Meaning                                                                                                                                                                                                                                                                                                                               |
| ------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `connect`           | required          | Factory that returns an rhea connection (`() => rhea.connect(...)`), opened or still opening. Called when the driver needs a connection and again after it is lost.                                                                                                                                                                   |
| `prefix`            | `bk`              | Prefix of every exchange and queue name, up to 32 characters of `a-z0-9._-`. Use it to share one vhost between applications.                                                                                                                                                                                                          |
| `consumerTimeoutMs` | `1_800_000`       | Quorum queue consumer timeout, set on every queue the driver declares. Becomes `capabilities.lease.maxMs`. Minimum 1000. See [Consumer timeout](#consumer-timeout).                                                                                                                                                                   |
| `prefetch`          | 2 × `maxInFlight` | Credit each consumer grants the broker: the messages being handled plus a buffer of the next ones. A lower value is raised to the subscription's `maxInFlight` (the worker's `concurrency`) without an error. See [Prefetch](#prefetch).                                                                                              |
| `publishTimeoutMs`  | `30_000`          | Longest a send waits for the broker to confirm a message. Under a resource alarm (disk or memory) RabbitMQ stops taking messages without refusing them; past this the send fails, and the broker may still store the message once the alarm clears. The declarations of `ensure` travel as messages too and fail after the same time. |
| `onError`           | `console.error`   | Gets errors the driver survives on its own: a lost connection that it reopens on next use, a consumer's failed attempt to connect (wrong credentials, an unreachable broker), which it repeats with backoff. They never reach the bus `onError`; pass your logger to both.                                                            |

The driver owns the connections that `connect` returns and closes them in `close()`. It reconnects
itself: when the connection is lost, the next `ensure`, `publish` or `stats` call opens a new one,
and every running `consume` loop reopens its session. It turns off rhea's own reconnect on the
connections it gets, because rhea would re-attach the old links under deliveries the driver can no
longer settle. Deliveries that were unsettled when the connection dropped are redelivered by the
broker; settling them afterwards does nothing.

rhea has no connect timeout, so the driver gives up on a connection that has not opened within
10 s, closes it and tries again. Without that, an attempt made during a network partition waits out
TCP's SYN retries, more than a minute after the network is back.

Each connection carries one session for publishing, one for the management node and one per
consumer, so a session that the broker ends (a link error, an oversized message) never takes the
others down.

## Topology

`ensure` declares, idempotently, through RabbitMQ's management node over the same AMQP connection
(no HTTP port needed):

| What                 | Name                               | Details                                                            |
| -------------------- | ---------------------------------- | ------------------------------------------------------------------ |
| Exchange per topic   | `{prefix}.{topic}`                 | `fanout`, durable                                                  |
| Queue per group      | `{prefix}.{topic}:{group}`         | durable quorum queue, bound to the topic exchange                  |
| Dead-letter exchange | `{prefix}.{topic}.{group}.dlq`     | the dead-letter topic of the group, `fanout`, durable              |
| Dead-letter queue    | `{prefix}.{topic}.{group}.dlq:dlq` | quorum queue of the group `dlq`, bound to the dead-letter exchange |

Every quorum queue is declared with:

- `x-queue-type: quorum`;
- `x-delivery-limit: -1`: without it RabbitMQ drops a message after 20 failed deliveries, and the
  core, not the broker, decides when to stop retrying;
- `x-consumer-timeout`: from the `consumerTimeoutMs` option.

A group's queue (not the dead-letter queue) also gets:

- `x-dead-letter-exchange: {prefix}.{topic}.{group}.dlq`;
- `x-dead-letter-strategy: at-least-once`: the queue moves a dead letter with publisher confirms of
  its own and keeps it until the dead-letter queue has it;
- `x-overflow: reject-publish`, which at-least-once dead-lettering requires. The driver sets no
  length limit, so nothing is ever rejected by it.

A queue is declared once with these arguments. Changing `consumerTimeoutMs` later makes `ensure`
fail (`409`, `inequivalent arg 'x-consumer-timeout'`), because RabbitMQ refuses to redeclare a queue
with different arguments: delete the queue (or set the timeout with a policy instead) and run
`ensure` again. Queues created by the AMQP 0-9-1 driver of earlier broker-kit versions lack the
dead-letter arguments and fail the same way (`inequivalent arg 'x-dead-letter-exchange'`): delete
them before switching.

A group created after a message was published does not receive it: the message was routed through
the bindings that existed at that moment. A message published to a topic that has no groups is
dropped (the broker settles it as `released`).

A message with `group` set skips the fanout exchange: it is sent to the address of the group's
queue, `/queues/{prefix}.{topic}:{group}`, so only that group sees it. If the queue does not exist
the broker releases the message, and the publish still succeeds.

An [AsyncAPI document](../guides/asyncapi.md#broker-addresses-and-bindings) generated with this
driver carries these names: each channel the exchange (as an `amqp` binding and as its AMQP 1.0
address), each `receive` operation its group's queue.

## Message format

On the wire every message follows the
[CloudEvents AMQP binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/amqp-protocol-binding.md)
in binary mode, so a service in another language reads and writes the same messages with any AMQP
client and no broker-kit. The driver maps the library's `Headers` like this:

| broker-kit                                                 | AMQP 1.0 message                                                               |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `ce-<attribute>` header (`ce-id`, `ce-type`, `ce-time`...) | application property `cloudEvents_<attribute>`, a string                       |
| `content-type` header                                      | the `content-type` property (an AMQP symbol, so printable ASCII only)          |
| any other header (`traceparent`, `bk-*`, your own)         | application property of the same name, a string                                |
| `id`                                                       | the `message-id` property                                                      |
| `body`                                                     | one `data` section, the bytes unchanged                                        |
| (always)                                                   | header `durable: true`                                                         |
| `notBefore`                                                | message annotation `x-opt-delivery-time`, an AMQP timestamp (absolute Unix ms) |

The binding allows `cloudEvents_` and `cloudEvents:` as the prefix; the driver writes `_`, which the
binding prefers for JMS compatibility, and reads both. On receive it maps the other way, and also
accepts attribute values that another publisher sent as native AMQP types (a timestamp becomes the
RFC 3339 string). The round trip through `publish` and `consume` is exact for every header,
including unicode and empty values. A `content-type` with a character outside printable ASCII is
rejected by `publish`, because the AMQP property cannot carry it.

`order.placed` as the driver sends it, captured by an AMQP 1.0 reader in the interop stand:

```json
{
	"message_id": "01a1dbe8-a837-7b77-96fe-3870dee69f10",
	"content_type": "application/json",
	"durable": true,
	"application_properties": {
		"cloudEvents_specversion": "1.0",
		"cloudEvents_id": "01a1dbe8-a837-7b77-96fe-3870dee69f10",
		"cloudEvents_source": "orders",
		"cloudEvents_type": "order.placed",
		"cloudEvents_time": "2026-11-14T21:13:40.151Z",
		"cloudEvents_subject": "o-1001",
		"traceparent": "00-6bc727efb16d2ad93e7ef9c960e49fdf-0e26d8a13ba5b6aa-01"
	},
	"body": "{\"orderId\":\"o-1001\",\"customer\":\"ada@example.com\",\"items\":[{\"sku\":\"KB-87\",\"quantity\":1}]}"
}
```

### AMQP 0-9-1 clients

RabbitMQ converts between the protocols, so an AMQP 0-9-1 client (Python `pika`, Go `amqp091-go`)
takes part too. It sees each application property as an entry of the `headers` table with the same
name (`cloudEvents_id`, `traceparent`, ... as long strings), the `content-type` as the
`content_type` property, the id as `message_id`, and `delivery_mode` 2. A 0-9-1 publisher writes
the same: `cloudEvents_*` headers, the `content_type` property, `message_id`, persistent delivery
mode. One difference: RabbitMQ turns 0-9-1 headers whose names start with `x-` into message
annotations rather than application properties, so such headers do not reach `Delivery.headers`.
Keep your own header names off the `x-` prefix. The
[Other languages](../guides/other-languages.md) guide has a service for each protocol.

## Capabilities

| Capability                                    | Value                                                                     |
| --------------------------------------------- | ------------------------------------------------------------------------- |
| `name` (of the driver, not in `capabilities`) | `rabbitmq`                                                                |
| `maxDelayMs`                                  | 31 536 000 000 (365 days)                                                 |
| `lease.kind`                                  | `connection`                                                              |
| `lease.maxMs`                                 | `consumerTimeoutMs` (1 800 000 by default)                                |
| `lease.extend`                                | `false`                                                                   |
| `dedup`                                       | `null`: queues do not deduplicate, and a send with a `dedupKey` throws    |
| `confirm`                                     | `durable`: `publish` resolves on the `accepted` outcome, after the quorum |
| `maxMessageBytes`                             | 16 711 680 (16 MiB minus 64 KiB, see [Limits](#limits))                   |

`publish` sends a batch in parallel on one anonymous sender link (every message names its exchange
or queue in `to`) and waits for the outcome of each: `accepted` resolves, `released` (no queue took
it) resolves as a drop, `rejected` fails. A message to an exchange that does not exist is rejected
with `amqp:not-found`, and `publish` says to call `ensure()`. A batch is not atomic: if one message
fails, the others may already be stored.

## Delays and retries

`notBefore` is sent as the `x-opt-delivery-time` message annotation, an AMQP timestamp. A time in
the past delivers at once. In testing a message published 800 ms ahead was delivered after 818 ms.

`retry(delayMs)` settles the delivery with the `modified` outcome and the annotation
`x-opt-delivery-time` set to now plus the delay (RabbitMQ's
[explicit delivery time](https://www.rabbitmq.com/docs/quorum-queues#delayed-retry)). The quorum
queue keeps the same message and holds it until then: no copy, no other group sees it, and a
pending retry does not use a `maxInFlight` slot. In testing a 1500 ms retry came back after 1506
to 1516 ms. A retry of 0 ms returns the message at once.

The broker accepted and held delays of 100 years in testing, but each delayed message costs several
times the memory of a ready one, so the driver caps `maxDelayMs` at one year.

Settles are fire-and-forget dispositions, like every AMQP acknowledgement: `ack()`, `retry()`,
`deadLetter()` and `release()` resolve once the disposition is sent. If the connection drops before
the broker processed it, the broker gives the message back as it does for a crashed consumer: at
once, with the next attempt number. It never applies a settle twice or keeps two copies; the driver
tests cut the connection at random moments under hundreds of retries and dead letters, and every
message ended up exactly once where it belonged.

## Dead letters

`deadLetter(headers)` settles the delivery with `modified`, `undeliverable-here: true` and one
message annotation per extra header, named `x-opt-<header>` (RabbitMQ only accepts annotations
with the `x-opt-` prefix there): `bk-dead-letter-reason` travels as `x-opt-bk-dead-letter-reason`.
The queue dead-letters the message to the group's dead-letter exchange with the at-least-once
strategy, so the broker moves it with internal confirms. The body, the properties and the
application properties stay as they were.

The driver reads the dead letter back with the original headers plus the annotated ones (on a name
clash the annotation wins, as the contract says). An AMQP 1.0 reader of the dead-letter queue sees
the extra headers as `x-opt-*` message annotations, next to RabbitMQ's own `x-opt-deaths`,
`x-first-death-*` and `x-last-death-*`; an AMQP 0-9-1 reader sees all of them as headers. The
driver takes only string-valued `x-opt-` annotations as headers, which leaves out the broker's
`x-opt-deaths` and `x-opt-delivery-time`.

## Attempt counting

The quorum queue counts deliveries itself. For every redelivery, whatever the reason, it raises
the `x-acquired-count` message annotation by one, so the driver computes:

```
attempt = x-acquired-count + 1     (x-acquired-count absent on the first delivery)
```

What RabbitMQ 4.4 counts, measured on one message walked through every way a delivery can end:

| Event                                | `x-acquired-count` | `x-delivery-count` |
| ------------------------------------ | ------------------ | ------------------ |
| first delivery                       | absent             | absent             |
| `modified`, `delivery-failed: false` | +1                 | unchanged          |
| `modified`, `delivery-failed: true`  | +1                 | +1                 |
| `released`                           | +1                 | unchanged          |
| receiver link detached               | +1                 | unchanged          |
| connection closed or cut             | +1                 | +1                 |
| consumer timeout                     | +1                 | unchanged          |

`x-delivery-count` (also the AMQP header's `delivery-count`) counts failures only, so it is not used
for attempts, and the driver never sets `delivery-failed`: `retry`, `deadLetter` and `release`
leave it alone, and so does aborting a consumer, which releases its unsettled deliveries.

A dead letter starts again at attempt 1 in the dead-letter queue, with one exception. RabbitMQ
carries `x-delivery-count` into the dead-letter queue and, until the message is first returned
there, reports it as `x-acquired-count` too. Because the driver never sets `delivery-failed`, that
count is 0 unless a connection was lost while the message was delivered in the group: then the
first delivery from the dead-letter queue reports one attempt more per lost connection. Later
deliveries from the dead-letter queue count correctly.

## Consumer timeout

The lease is bound to the connection. RabbitMQ takes a delivery back when its session or connection
goes away, and also when it stays unsettled longer than the queue's consumer timeout. Over AMQP 1.0
the receiver link stays attached after a timeout: the broker returns the message to the queue (to
another consumer, or to the same one once it has credit) and ignores a late settle of the old
delivery, which keeps its `maxInFlight` slot until it is settled. A job that can run longer than
`consumerTimeoutMs` is therefore delivered a second time while the first run is still going, so
set the option above the longest job. There is no `extend()`. A worker or subscriber whose
`timeoutMs` is not shorter than `consumerTimeoutMs` throws a `RangeError` when it is created, and
the default `leaseMs` is capped at `consumerTimeoutMs`, so a low timeout needs no `leaseMs` of its
own. A `leaseMs` you pass is checked against that cap and has no other effect: the broker takes a
delivery back after `consumerTimeoutMs`, whatever `leaseMs` says. The timeout also runs for messages that wait in the [prefetch](#prefetch) buffer, which the
check cannot see: keep `timeoutMs` well below `consumerTimeoutMs` when handlers are long.

In testing a 3 s timeout took the delivery back after 3.0 s.

## Prefetch

A consumer grants the broker AMQP link credit for `prefetch` messages. It hands at most
`maxInFlight` of them to your handlers at a time; the rest wait in a buffer in the process, so a
handler that finishes finds the next message already there. Credit is topped up as deliveries are
settled, in one flow frame once half of the buffer is free, so the buffer plus the deliveries being
handled never exceed `prefetch`.

The buffer also sets how many messages a failure can deliver twice. Acknowledgements are not
answered by the broker, so when the connection dies unnoticed the worker keeps handling buffered
messages whose acknowledgements are lost with it: up to `prefetch` duplicates per worker, not
`concurrency` (see [Failure guarantees](../reference/failure-guarantees.md#duplicates-come-only-from-work-in-flight)).

Without a buffer (`prefetch` equal to `maxInFlight`) every settle has to travel to the queue and
come back as the next delivery before that handler slot works again. On a quorum queue that round
trip includes a Raft write, flushed to disk: one cycle took 7 ms on an idle broker in testing (0.1 ms
on a classic queue) and 27 ms while publishers kept the queue busy, so a slot handled at most about
37 messages per second however fast the handler was. The load stand, 20 000 jobs published by 32
concurrent `enqueue` calls to one worker of concurrency 20, on one broker:

| `prefetch`           | Handled msg/s                       | Latency p50 / p99, ms |
| -------------------- | ----------------------------------- | --------------------- |
| 20 (= `maxInFlight`) | 726                                 | 10 695 / 19 794       |
| 40 (the default)     | 1 330                               | 4 483 / 7 437         |
| 200                  | 2 707 (as fast as it was published) | 12 / 19               |

Under a burst the latency is time spent waiting in the backlog. A buffered message is not handled
yet, but the broker counts it as delivered, which is what a larger `prefetch` costs:

- **Fairness.** Competing consumers of a group share the backlog by credit: one with a large buffer
  takes messages that an idle one could have started right away. With slow jobs keep `prefetch`
  close to `maxInFlight`.
- **Attempts.** A buffered message comes back with `attempt + 1` when the consumer stops: on abort
  and when the iteration ends (the driver detaches the link, which returns every unsettled message
  the way a release does), and when the process dies. It was never handled, so there is no
  duplicate, but a process that crashes repeatedly spends attempts of up to `prefetch` messages
  that never ran.
- **Consumer timeout.** The queue's consumer timeout runs from the moment the broker pushed the
  message, not from when a handler started it. A message that waited in the buffer for half of
  `consumerTimeoutMs` is given back instead of handed out, so a long job never starts so late that
  the broker hands it to another consumer while it runs. It comes back with `attempt + 1`.
- **Memory.** The buffer holds whole messages.

`stats` counts buffered messages as `waiting`.

The default of twice `maxInFlight` doubles the throughput of fast handlers while a buffered message
waits for about one handler run. For short handlers, raise it: RabbitMQ's own guidance for AMQP 1.0
consumers starts at a few hundred credits, Spring AMQP prefetches 250 per consumer, MassTransit
`max(2 × CPU cores, 16)` and NServiceBus three times the concurrency. For jobs that run for minutes,
set it to `maxInFlight`.

## Dead connections

A connection that goes silent (a NAT gateway or load balancer that dropped its state, a pulled
cable) sends no reset, so nothing notices it until a timeout fires. rhea closes a connection on
which no frame arrived for twice its `idle_time_out`; RabbitMQ sends heartbeats so that a healthy
connection is never idle that long. Set `idle_time_out` in `rhea.connect`, as in [Setup](#setup):
without it rhea relies on the broker's side, and a connection that stays black-holed is never
closed.

In the integration stand, with the worker's packets dropped for 90 s:

| Scenario                                        | `idle_time_out: 10_000` | rhea's default           |
| ----------------------------------------------- | ----------------------- | ------------------------ |
| The network comes back                          | work resumes 1 s after  | 25 s after               |
| The open connections stay dead (NAT state lost) | work resumes 1 s after  | the worker never resumes |

The driver also gives up on opening a connection after 10 s, so a reconnect started during the
outage does not wait out TCP's retransmissions.

"Work resumes" is about new messages. The ones the broker had already pushed to the dead
connection (the deliveries being handled and the [prefetch](#prefetch) buffer) stay locked to it
until RabbitMQ itself closes that connection, which it does only once its own idle timeout for
that connection passes without a frame from the client. They come back then, with one attempt
more; until then `stats` does not count them at all.

## Clusters

The driver opens a new connection through `connect` every time it loses one, so on a cluster let
`connect` pick a node: the next one of a list each call, or a load balancer in front of the nodes.
A node that is down then costs one failed attempt, and the next call reaches another node. Quorum
queues are replicated to three nodes by default, and a message counts as confirmed once a majority
has written it.

In the integration stand, on three nodes with `connect` going round them, the node that led the
job's queue was killed (SIGKILL) or stopped under traffic and started again 5 s later. Leadership
moved to another node, the worker reconnected, and every confirmed message was handled, retries and
delayed messages included; the only duplicates were the deliveries being handled at that moment.

## Stats

`stats` asks the management node for the queue (`GET /queues/{name}`):

- `waiting` is the queue's ready messages plus the ones the broker already pushed to this
  process's consumers and that were not handed out yet.
- `inFlight` and `delayed` are not reported: the queue's `message_count` covers ready messages
  only. The HTTP management API has both numbers (`messages_unacknowledged`, `messages_delayed`),
  but they lag by several seconds.

## Limits

- Topic and group names follow `assertName`; the longest dead-letter exchange name stays under
  RabbitMQ's 255-byte limit as long as `prefix` is short.
- RabbitMQ's `max_message_size` (16 MiB by default) counts the whole encoded message: body,
  properties, application properties and annotations, 68 bytes of overhead at the least. A message
  over it makes the broker end the whole session (`amqp:link:message-size-exceeded`). The driver
  therefore declares 64 KiB less as `maxMessageBytes` and, before sending, also checks an upper
  bound of the encoded size; a message past it is rejected by `publish`.
- Flow control: each consumer grants `prefetch` credit and tops it up as deliveries are settled,
  so the broker never pushes more than `prefetch` unsettled messages, and at most `maxInFlight` of
  them are handed out (see [Prefetch](#prefetch)).
- rhea 3.0.5 merges the dispositions it writes in one tick into ranges without always comparing
  their outcomes, so an `ack()` and a `retry()` settled together could both be sent as accepted. The
  driver works around it: one batch of dispositions is either accepts only or a single other
  outcome, and the next batch waits for rhea's next write.
