# Changelog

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
