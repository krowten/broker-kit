---
description: What to set before broker-kit runs in production - client timeouts per broker, shutdown, idempotency, error reporting, alerts, persistence and retention.
---

# Production checklist

Each point links to the page that explains it and shows the code.

## Every driver

- [ ] **Handlers are idempotent.** Every driver delivers at least once.
      [Idempotent handlers](./idempotent-handlers.md)
- [ ] **`SIGTERM` closes the bus,** and the orchestrator waits longer than `shutdownTimeoutMs`
      plus 5 s, the most `close()` takes (Kubernetes: `terminationGracePeriodSeconds`). Node runs as the container's main process, not
      under `npm start`. [Tutorial: Deploy](../guides/tutorial.md#deploy)
- [ ] **`onError` goes to your logger,** not only to `console.error`: the bus option, and the
      driver's own on PostgreSQL, RabbitMQ and NATS (`postgres({ onError })` and the like), which
      gets the errors the driver survives on its own, such as a lost connection. [Errors](../reference/errors.md#while-consumers-run)
- [ ] **`source` names the service** (`createBus({ source: 'orders-api' })`), so every message
      says who sent it. [Configuration](../reference/configuration.md#createbusoptions)
- [ ] **Someone is alerted on dead letters** and on a growing backlog.
      [Monitoring and alerts](../recipes/monitoring.md)
- [ ] **`timeoutMs` fits the slowest job,** and handlers pass `ctx.signal` on to what they wait
      for. [Jobs: Options](../guides/jobs.md#options)
- [ ] **Consumers start before producers send events:** an event reaches the groups that exist when
      it is published. [Concepts](../guides/concepts.md#topic-and-group)
- [ ] **Tracing reaches your backend,** if you use one: register an OpenTelemetry SDK.
      [OpenTelemetry](../guides/opentelemetry.md)

- [ ] **Connections are encrypted** (TLS to the database or broker) when they leave a trusted
      network, and payloads that need it are encrypted before they are sent: broker-kit stores them
      as they are. [SECURITY.md](https://github.com/krowten/broker-kit/blob/main/SECURITY.md)
- [ ] **Services run with the least rights they need.** Topics and groups are declared once at
      startup or deploy (`ensure`); a role that only sends and consumes needs no rights to create
      them. For PostgreSQL the grants are in [How jobs are stored](../drivers/postgres.md#how-jobs-are-stored)
      (sending and consuming) and [Publishing from SQL](../drivers/postgres.md#publishing-from-sql)
      (sending only).

## PostgreSQL

- [ ] The pool has `keepAlive`, `query_timeout` and `connectionTimeoutMillis`, so a silent
      connection fails instead of hanging, and `error` listeners on the pool and its clients, so a
      broken one does not end the process. [Dead connections](../drivers/postgres.md#dead-connections)
- [ ] With a standby: the pool connects to an address that follows the primary, and you know whether
      a failover may lose the last commits. [Failover](../drivers/postgres.md#failover)
- [ ] The pool is large enough: every consumer claims through it, and the `LISTEN` connection
      holds one for good. With `notify` on, `max: 1` leaves no connection for anything else, and
      the driver refuses such a pool when it is created.
- [ ] Transactions in the database stay short (`idle_in_transaction_session_timeout`), so vacuum
      can clean the queue table. [Retention and vacuum](../drivers/postgres.md#retention-and-vacuum)
- [ ] Behind PgBouncer in transaction mode: `notify: false`.
      [LISTEN/NOTIFY and PgBouncer](../drivers/postgres.md#listennotify-and-pgbouncer)

## RabbitMQ

- [ ] `rhea.connect` gets `idle_time_out`, or a black-holed connection is never closed.
      [Dead connections](../drivers/rabbitmq.md#dead-connections)
- [ ] `consumerTimeoutMs` is above the longest job: RabbitMQ cannot extend a lease.
      [Consumer timeout](../drivers/rabbitmq.md#consumer-timeout)
- [ ] `prefetch` suits the jobs: higher for short handlers, equal to the concurrency for jobs that
      take minutes. A message that waits in the buffer for half of `consumerTimeoutMs` is handed back
      and comes again with `attempt + 1`, so long jobs with a buffer can use up attempts without
      running. [Prefetch](../drivers/rabbitmq.md#prefetch)

## NATS JetStream

- [ ] The connection pings often (`pingInterval: 10_000`) and keeps reconnecting
      (`maxReconnectAttempts: -1`). [Dead connections](../drivers/nats.md#dead-connections)
- [ ] `replicas` matches the cluster (3 on a three-node cluster); the default of 1 keeps each
      stream on one server. [Options](../drivers/nats.md#options)

## Redis Streams

- [ ] The client has `pingInterval`, `socket.socketTimeout` and a `reconnectStrategy`; without the
      last one node-redis stays closed after a timeout.
      [Dead connections](../drivers/redis.md#dead-connections)
- [ ] AOF persistence is on (`appendonly yes`), or a crash loses the last snapshot's worth of
      messages. [Persistence and replication](../drivers/redis.md#persistence-and-replication)
- [ ] `maxmemory-policy` is `noeviction`: an evicting Redis deletes queued messages.
      [Persistence and replication](../drivers/redis.md#persistence-and-replication)
