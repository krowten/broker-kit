# Changelog

## Unreleased

- PostgreSQL: a worker that settled a delivery late could delete, retry or dead-letter another
  message. It took a promoted standby that had missed the last commits, or a database restored
  empty or from a backup: both number new rows from an earlier point, and a delivery was matched
  by row number and attempt only. It is matched by the message id as well now.
- PostgreSQL: a connection that broke while the driver created its schema or sent a batch over
  32 MiB no longer ends the process with an unhandled `error` event. The call rejects, as before.
- Docs: the PostgreSQL examples keep the process alive when a connection breaks inside your own
  transaction (`pool.on('connect', ...)`, `client.release(true)`); the old ones did not. If you
  copied them, take the new ones over. A new section covers failover.

## 0.3.0

- A worker that lost the broker now waits at most 5 s between attempts to reconnect, not 30 s, so it
  is back within the 30 s the docs promise, also behind PgBouncer. The PostgreSQL driver's own
  waits stop at 5 s instead of 10 s.
- NATS and Redis: `requeue` no longer shortens the leases of a running dead-letter consumer to 60 s,
  which could hand a letter it was still handling to `requeue` as well. On NATS the group also kept
  the shorter `AckWait` afterwards. On Redis this takes effect once the dead-letter consumer runs
  this version too. For driver authors: `Subscription.keepGroupLease`, optional, with a conformance
  scenario.
- AsyncAPI: with a RabbitMQ or NATS driver, the header schema uses the names those brokers carry
  (`cloudEvents_id`, `ce-datacontenttype`, `x-opt-bk-dead-letter-*`...) instead of the library's,
  so code generated from the document reads the right headers. A document generated with one of
  those drivers changes, and code generated from an earlier one has to be regenerated. For driver
  authors: `ChannelDescription.headerName`, optional.

## 0.2.0

- PostgreSQL: the SQL functions `publish` and `enqueue` check their input by the library's rules.
  They reject header names and values `bus.enqueue` rejects, a `source`, `subject`, `id` or
  `dedup_key` with a line break or edge spaces, an empty `dedup_key`, a `dedup_window` that is
  not positive, a topic ending in `.dlq` and the group `dlq`. The size limit now counts headers
  as well as the body and keeps 2 KiB for dead-letter headers, like `bus.enqueue`. Calls that
  used to pass may now fail.
- PostgreSQL: `NOTIFY` goes out on a channel named after the schema instead of `broker_kit`, so
  schemas in one database no longer wake each other. Nothing changes with the default schema.
  With another one, processes on 0.1 and on this version do not wake each other while both run:
  their messages wait for the next poll, up to `pollIntervalMs`.
- PostgreSQL: while the database keeps failing, consumers and the `LISTEN` connection wait twice
  as long after each failure, up to 10 s, instead of retrying at a fixed rate. An `onError` that
  throws no longer causes an unhandled rejection, `close()` waits for lease extensions in flight,
  and a consumer stopped while it claims releases every message it held.
- Redis: a delayed message for several groups is stored once instead of once per group, and
  groups of other programs on the topic stream no longer get delayed sets nobody reads. With
  `entryFormat`, a message travels to Redis once instead of in both layouts, and `encode` is no
  longer called for delayed messages, which never reach the topic stream. Whether a message is
  delayed is now decided by the sender's clock, as on the other drivers. Upgrading: consumers on
  0.1 do not see delayed events this version sends to several groups. The events are kept, and
  delivered once a consumer of the group runs this version, so upgrade consumers first.
- `timeoutMs` now bounds the whole delivery: an async schema and consume middleware as well as
  the handler. One that never finished used to hold its slot and extend its lease for good. A
  schema that runs out of time is retried like a slow handler, not dead-lettered as invalid.
  `next()` still rejects with `HandlerTimeoutError` in consume middleware, but the attempt has
  failed by then: middleware can no longer turn a timeout into a success or another error. The
  error's text is now `Handling timed out after … ms`.
- AsyncAPI: two contracts on one topic, a group name that breaks the naming rules and the group
  `dlq` in `consumes` now throw a `TypeError` instead of producing a wrong document, also without
  a driver. Dead-letter channels require only the `bk-dead-letter-*` headers, since an invalid
  message may lack the CloudEvents ones; `bk-requeued-from` is described. A `Date` in a schema
  is written as JSON does, and a cyclic schema throws instead of overflowing the stack.
- NATS: a message another client sent close to `max_payload` is dead-lettered without the headers
  that do not fit, instead of coming back forever. A dead letter whose
  publish outlasts the lease is no longer acknowledged, which could have removed the copy the
  server had redelivered to another consumer.

## 0.1.0

First release.

- Jobs (`defineJob`, `enqueue`, `work`) and events fanned out to consumer groups (`defineEvent`,
  `publish`, `subscribe`), validated with any Standard Schema library.
- Drivers for PostgreSQL 15+ (`pg`, transactional enqueue with `publishIn`), RabbitMQ 4.4+ (AMQP
  1.0 with `rhea`), NATS JetStream 2.12+ and Redis Streams 8.4+ (standalone and Cluster), plus an
  in-memory driver for tests. Broker clients are passed in by the application.
- Messages in CloudEvents 1.0 binary mode with W3C trace context, on RabbitMQ and NATS following
  the official CloudEvents bindings, so services in other languages send and read them with their
  broker's own client. PostgreSQL adds the SQL functions `enqueue` and `publish` for any language.
- RabbitMQ: `publishTimeoutMs` (30 s by default) fails a send or a declaration the broker does not
  answer, as under a disk or memory alarm, instead of waiting for good. RabbitMQ and NATS: an `onError` option
  reports a lost connection the driver or client survives on its own.
- Redis: `entryFormat` lays out the entries of topic streams in another program's format, to share
  a topic with services on FastStream, Watermill or anything else with a layout of its own.
- Retries with exponential backoff and jitter, timeouts, `NonRetryableError`, a dead-letter topic
  per group, requeue to the group that failed, and counters through `stats`.
- Delays, deduplication and lease extension where the backend allows; an option a driver cannot
  honour throws when it is used instead of being ignored.
- A message another program wrote broken is dead-lettered as `invalid-message` instead of failing
  its consumer over and over.
- Consumers reconnect after broker failures and declare their topology again, so they recover from
  a broker that lost its data. `bus.close()` lets running handlers finish within
  `shutdownTimeoutMs` and returns at most 5 s later, even on a connection that went silent.
- OpenTelemetry spans and metrics for sending and handling, following the messaging semantic
  conventions 1.45.0.
- `broker-kit/asyncapi`: an AsyncAPI 3.0 document from the contracts, with each topic's broker
  address and bindings when given a driver.
- `broker-kit/conformance`: the scenarios every driver passes, for third-party drivers.
