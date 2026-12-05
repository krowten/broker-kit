---
description: Known limitations of broker-kit by area - the core, and each driver.
---

# Limitations

broker-kit is at version 0.x. This page collects what it does not do yet, so that you can
check it before you depend on it. Each driver page has the details.

## All drivers

- **Delivery is at-least-once.** A handler can run more than once for one message. Keep handlers
  idempotent (see [Concepts](../guides/concepts.md)). `dedupKey` only drops duplicates at publish
  time, within the driver's window.
- **A group sees only messages published after it was created.** A message published to a topic
  that has no groups is dropped (except for jobs, which declare their group on `enqueue`).
- **Batches are not atomic** on RabbitMQ, NATS and Redis: when one message of a `publish` batch
  fails, others may already be stored. PostgreSQL and memory publish a batch atomically.
- **No strict ordering.** Retries and delays reorder messages within a group.
- **A silent network failure needs client timeouts.** With their defaults, `pg` (no keepalive, no
  query timeout), the NATS client (a ping every 2 minutes) and node-redis (no ping, no socket
  timeout) wait on a connection that a NAT or load balancer dropped without a reset, and the worker
  stops handling work until it restarts. Each driver page lists the options to set, under
  "Dead connections".
- **Delays follow the sender's clock.** `delayMs` and `at` become an absolute delivery time,
  computed from the clock of the process that sends, on every driver. A clock that is a minute ahead
  delays by a minute more; one behind delivers early, or at once when the time is already past.
  Retries on RabbitMQ follow the worker's clock the same way; PostgreSQL and Redis measure retry
  delays and leases by the broker's clock, and NATS hands the server a relative delay. Nothing is
  lost or held forever. Keep the clocks in sync (NTP).
- **A timed-out handler keeps running.** JavaScript cannot stop it; the job is retried while the
  first run may still be going. Pass `ctx.signal` to what the handler waits on.

## Core

- **Dead letters are not validated.** Their payload may be the reason they are there; you parse
  the body yourself.
- **Stats depend on the driver.** `bus.stats` throws on a driver without counters, and reports
  fewer fields on some (see below).
- **No history, priorities or cron.** Completed messages are not kept, and there is no scheduler
  for recurring jobs.

## PostgreSQL

- **`LISTEN` needs a dedicated pool connection.** With `notify: true` the driver holds one
  connection for the lifetime of the driver. Size the pool for it.
- **PgBouncer in transaction pooling mode needs `notify: false`.** `LISTEN` does not work through
  it. Consumers then rely on polling, so idle latency is up to `pollIntervalMs`.
- **One row per group per message.** Fan-out multiplies storage and writes by the number of groups.
- **Queue churn needs vacuum care.** Long transactions anywhere in the database stop autovacuum
  from cleaning the table.
- **A full disk stops the server.** When PostgreSQL cannot write its WAL it fails the write with
  `No space left on device` and then shuts down; the driver reconnects once the server is back.
- **Large bodies are expensive.** Bodies up to 64 MiB are accepted, but they travel as hex text in
  the insert.
- Needs PostgreSQL 15+ (tested on 15 and 18); the driver does not check the server version.

## RabbitMQ

- **No deduplication.** `dedupKey` throws on this driver.
- **Stats report only `waiting`.** The management node over AMQP reports ready messages only, not
  unsettled or delayed ones.
- **A dead letter can start above attempt 1.** If a connection was lost while the message was
  delivered in its group, its first delivery from the dead-letter queue reports one attempt more
  per lost connection: RabbitMQ carries its failure count into the dead-letter queue.
- **Headers named `x-*` from AMQP 0-9-1 publishers are dropped.** RabbitMQ turns them into message
  annotations, which the driver does not read as headers (except `x-opt-*` strings).
- **`content-type` must be printable ASCII**: it travels as the AMQP `content-type` property, a
  symbol.
- **The consumer timeout is fixed per queue.** `consumerTimeoutMs` is set when a queue is
  declared; changing it later makes `ensure` fail (`inequivalent arg 'x-consumer-timeout'`) until
  you delete the queue or move the setting to a policy.
- **No lease extension.** A job that runs longer than the consumer timeout is delivered a second
  time while the first run is still going.
- **Needs RabbitMQ 4.4+** (quorum queues with delayed delivery over AMQP 1.0) and rhea 3.0.5+. The
  delayed-message plugin is not used.
- Delays are capped at 365 days; every delayed message costs memory in the queue.

## NATS JetStream

- **Needs NATS Server 2.12+** for the Message Scheduler.
- **Do not set limits on broker-kit's streams** (`max_bytes`, `max_msgs`, `max_age`). Streams that
  hold scheduled messages cannot use `discard: new`, so at a limit the server silently drops the
  oldest messages, confirmed ones included. Limit the server's or the account's JetStream storage
  instead: a full store fails the send with `insufficient resources`.
- **A group created before a scheduled message fires also receives it.** The server publishes the
  message to the topic at the due time, so every group that exists then gets it, not only the
  groups that existed when it was scheduled.
- **Delays are capped at 7 days.** A delayed retry survives a server restart and a leader change in
  a cluster; when the group's consumer leader changes, retries waiting out their delay can arrive a
  few seconds late.
- **Maximum message size is the server's `max_payload`**, 1 MiB by default, headers included.
- **A message re-published within the dedup window with a known id is dropped**, for example a
  dead letter moved back by hand. Give it a new id.
- **`dedupWindowMs` belongs to the stream**, so every process that ensures a topic sets it: give
  all of them the same value, or the last one to start wins.
- **A settle call after the lease ran out is ignored**, and the message is redelivered. A handler
  that overruns its lease runs twice.
- **`inFlight` includes retries waiting out their delay**, and `delayed` does not include them.
- **A dead letter is two steps**: published to the dead-letter topic, then acknowledged. A crash
  between them leaves it in both places, so the group handles it once more.

## Redis Streams

- **Needs Redis 8.4+** (`XREADGROUP ... CLAIM`, `XACKDEL`): self-hosted Redis Open Source, or Redis
  Cloud and Redis Software with a database on 8.4 or newer. Valkey, and the managed services built
  on it (ElastiCache, MemoryDB, Memorystore and others), have neither command. See
  [Managed services](../drivers/redis.md#managed-services).
- **Delete messages by hand with `XDELEX ... DELREF`, not `XDEL`.** A plain `XDEL` of a message a
  consumer has taken leaves it pending in its group forever.
- **On a Redis Cluster one topic lives on one shard.** All keys of a topic, its dead-letter topics
  included, share the topic's hash tag, so `deadLetter` and `retry` stay atomic. Moving a slot while
  delayed messages are published to it can lose some of them. Replicas are not read. A primary
  failover or a slot migration while consumers run has not been tested.
- **Publish is confirmed when Redis accepted it** (`confirm: 'accepted'`). Persistence and
  replication are asynchronous: a failover can lose acknowledged writes. Enable AOF.
- **Expired leases are noticed up to `pollIntervalMs` late**, and only while some consumer of the
  group is reading.
- **One connection per running consumer.**
- **A group that never consumes keeps every message of its topic in memory**, and a delayed
  message is stored once per group.
