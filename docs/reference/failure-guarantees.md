---
description: What broker-kit promises when a broker, the network or a process fails - lost and duplicated messages, recovery time, error reporting, shutdown, full brokers, clocks, failover and data loss - and what the integration stand measured on every driver.
---

# Failure guarantees

Delivery in broker-kit is at-least-once. This page says what that means when something breaks: what
can and cannot be lost, how many duplicates to expect, how long recovery takes and where the errors
show up. Every guarantee below is checked on every driver by the resilience stand of the integration
suite (`integration/README.md` in the repository), which breaks brokers, networks and processes
under traffic and compares what the producer was told with what the handlers saw. The numbers on
this page come from its last full run.

## When they hold

- **The broker is set up to keep what it confirms**: PostgreSQL with `fsync` and
  `synchronous_commit` on (the defaults), RabbitMQ with the quorum queues the driver declares,
  NATS with the file storage `ensure` creates, Redis with AOF and `maxmemory-policy noeviction`
  ([Persistence and replication](../drivers/redis.md#persistence-and-replication)).
- **The clients are set up as in the "Dead connections" section of each driver page**
  ([PostgreSQL](../drivers/postgres.md#dead-connections),
  [RabbitMQ](../drivers/rabbitmq.md#dead-connections), [NATS](../drivers/nats.md#dead-connections),
  [Redis](../drivers/redis.md#dead-connections)): timeouts, pings and a reconnect strategy that
  does not give up. With the client libraries' defaults a silently dropped connection can stop a
  worker for good.
- **The failure is temporary**: the broker, the network or the process comes back. A broker that
  comes back without its data is covered at the end of the page, with weaker promises.

## A confirmed send is not lost

When `enqueue` or `publish` resolves, the message will be handled at least once, or end up in the
dead letters. This holds through `SIGKILL` of the producer or the worker, a broker restart or
freeze, a cut, slow or silently partitioned network, and connections that a NAT or load balancer
dropped without telling either side. In every scenario of the stand where the broker kept its data,
every message the producer got a confirmation for was handled. Where it did not, see
[Broker failover](#broker-failover) and [A broker that lost its data](#a-broker-that-lost-its-data).

## A failed send says so

A send that does not resolve rejects, within 35 s in the stand. A rejection means the message may or
may not have been stored: [When the broker is unreachable](./errors.md#when-the-broker-is-unreachable)
lists, per driver, which errors mean "not stored" and which mean "maybe". Sending again is safe only
with a `dedupKey` on a driver that deduplicates, or a handler that tolerates a second copy.

Two cases take longer than a broken connection:

- **RabbitMQ under a resource alarm** (disk or memory) holds a send without an answer. The driver
  gives up after `publishTimeoutMs`, 30 s by default.
- **NATS** fails a send whose acknowledgement did not arrive after the client's request timeout,
  about 5 s.

The Redis client queues commands while it is disconnected and sends them after reconnecting; a send
then waits for the reconnect instead of failing. Create the client with `disableOfflineQueue: true`
in a process that must not wait out an outage (see [Redis: Dead connections](../drivers/redis.md#dead-connections)).

## Duplicates come only from work in flight

After a failure, only the messages a worker held and the broker had not taken an acknowledgement for
are delivered again. A message whose acknowledgement the broker took is not delivered again, and the
attempt number of a message never goes down. The exception is a
[failover](#broker-failover) to an asynchronous replica of Redis or PostgreSQL, which can undo
acknowledgements and attempts the old primary had already taken.

How many a worker can hold depends on the driver:

| Driver                  | Duplicates per worker the failure hit, at most |
| ----------------------- | ---------------------------------------------- |
| PostgreSQL, NATS, Redis | `concurrency`                                  |
| RabbitMQ                | `prefetch` (2 × `concurrency` by default)      |

On RabbitMQ an acknowledgement is not answered by the broker. When the connection dies without the
driver noticing at once (a network partition, a broker that stops reading before it shuts down), the
worker goes on handling the messages waiting in its [prefetch](../drivers/rabbitmq.md#prefetch)
buffer, and their acknowledgements are lost with the connection: the broker delivers them again.
Set `prefetch` to `concurrency` to bring the bound down to `concurrency`, at the cost of throughput.

In the stand, with 5 handlers per worker, PostgreSQL, NATS and Redis never saw more than 5
duplicates per scenario and RabbitMQ (prefetch 10) up to 8; only the asynchronous PostgreSQL
failover brought back more. A send that failed with "maybe" and was
sent again is a second message, not a redelivery; give it a `dedupKey` if that matters.

## Recovery on its own within 30 s

Once the failure is over (the broker accepts connections, the network is back, the process was
started again), the first new job starts within 30 s, without restarting the application. The stand
measured:

| Failure                                             | Measured                                                                      |
| --------------------------------------------------- | ----------------------------------------------------------------------------- |
| Broker restart                                      | all 300 jobs handled 6 to 9 s after the restart began; 19 s through PgBouncer |
| Broker frozen for 40 s, longer than every heartbeat | first job within 0.1 s of the broker coming back                              |
| Worker silently cut off for 90 s                    | first job 0.4 to 3 s after the network came back                              |
| The same, with the old connections left dead        | first job 0.5 to 3 s after the network came back                              |
| Producer silently cut off for 60 s                  | first job 0.2 to 3.2 s after the network came back                            |

A worker reconnects with a backoff that starts at 100 ms and doubles up to 5 s (see
[Connection errors](../guides/jobs.md#connection-errors)), so after a long outage the first attempt
after recovery is at most 5 s away. The rest of the 30 s is for what stands in between: PgBouncer
keeps refusing logins for a while after the database is back (`server_login_retry`, 15 s by default;
the stand saw 23 s).

A delivery that was on its way to a worker when the connection broke may come back only after its
lease: up to `leaseMs` later (`AckWait` on NATS). It is late, with one attempt more, not lost.

## The application hears about a lost connection

Every lost connection reaches at least one error handler you can set, no later than the client
noticed it. Recovery is not reported. Where it goes depends on the driver, so pass your logger to the
bus `onError`, to the driver's `onError` and to the client's own error event:

| Driver     | Where a lost connection is reported                                                             |
| ---------- | ----------------------------------------------------------------------------------------------- |
| PostgreSQL | `postgres({ onError })` (a failed poll, the `LISTEN` connection), the `pg` pool's `error` event |
| RabbitMQ   | `rabbitmq({ onError })`                                                                         |
| NATS       | `nats({ onError })`: the client's `disconnect`, `staleConnection` and `error` statuses          |
| Redis      | the bus `onError` (the delivery stream breaks), the node-redis client's `error` event           |

A send that fails rejects, as above. The exception is the start: a NATS connection made with
`waitOnFirstConnect: true` waits for the server without reporting anything, because the driver does
not exist yet.

## `close()` returns in bounded time

`bus.close()` returns within `shutdownTimeoutMs` plus 5 s, even when the broker is dead, frozen or
cut off silently. Messages that were not acknowledged by then go back to the broker, or come back
after their lease, as after a crash. With `shutdownTimeoutMs: 10_000` and the broker frozen,
`close()` took 15 s on PostgreSQL, RabbitMQ and Redis (the full bound: the last acknowledgements
never get an answer) and 2 s on NATS. See [Shutting down](../guides/jobs.md#shutting-down).

## Starting while the broker is down

A process that starts before its broker does not exit. Consumers retry `ensure` with backoff and
report each failure to the bus `onError` with phase `start`; sends reject meanwhile. Once the broker
is up, work starts as in recovery above. What the connection does before that is up to the client:

- the `pg` pool and the RabbitMQ driver open connections on first use;
- node-redis `connect()` keeps trying under its `reconnectStrategy` and reports each failure to the
  `error` event;
- the NATS `connect()` fails at once unless it is given `waitOnFirstConnect: true`.

In the stand the broker started 20 s after the worker and the producer, and every job was handled.

## A full broker fails sends, does not hang

When the broker refuses writes (Redis at `maxmemory`, a RabbitMQ disk or memory alarm, a NATS
storage limit), sends reject within 30 s, what was confirmed before is kept, and work goes on by
itself once there is room again. Redis and NATS reject at once; RabbitMQ after `publishTimeoutMs`.
Under a RabbitMQ alarm the declarations of `ensure` wait the same time and fail, and a consumer that
starts reports them with phase `start` and tries again.

PostgreSQL that runs out of disk for its write-ahead log stops by itself. For it, "work goes on"
means after the server is restarted with room to write, as after any restart.

## Delays and clocks

A delayed message or a retry is never lost or held forever because clocks disagree. When its delivery
time is already past, it is delivered at once. A wrong clock can only move it:

- **A delay given on send** (`delayMs` or `at`) becomes an absolute delivery time computed from the
  clock of the process that sends, on every driver. A sender whose clock is a minute ahead delays by
  a minute more; one behind delivers early, or at once.
- **Retry delays and leases** are measured by the broker's clock on PostgreSQL and Redis, and by the
  server on NATS, which gets a relative delay. On RabbitMQ a retry gets an absolute time from the
  worker's clock: in the stand, with the worker's clock 30 s behind, every retry came at once.
- **A NATS restart** rounds the times of pending deliveries down to whole seconds: a retry that
  waited out its delay through the restart may come up to 1 s early, and a lease may end up to 1 s
  sooner. See [NATS](../drivers/nats.md#delays).

Keep the clocks in sync with NTP. See [Limitations](./limitations.md#all-drivers).

## Broker failover

The driver reconnects to the new leader or primary as in recovery above. Whether confirmed messages
survive is up to the broker:

| Broker     | Setup                            | Confirmed messages on failover                                              |
| ---------- | -------------------------------- | --------------------------------------------------------------------------- |
| RabbitMQ   | quorum queues on 3 nodes         | kept: a send is confirmed after a majority wrote it                         |
| NATS       | 3 nodes, `replicas: 3`           | kept: a publish is confirmed after a quorum stored it                       |
| Redis      | a replica promoted to primary    | the last writes before the failure can be lost: replication is asynchronous |
| PostgreSQL | a synchronous standby promoted   | kept, if the standby promoted is the synchronous one                        |
| PostgreSQL | an asynchronous standby promoted | the last commits before the failure can be lost                             |

In the stand the node that led a RabbitMQ quorum queue or a NATS stream (or its consumer, or the
NATS meta group) was killed under traffic, retries and delayed messages included, and nothing
confirmed was lost. The Redis replica took over without losing anything in that run, but nothing
stops it from doing so.

On PostgreSQL the stand killed the primary of a synchronous standby under traffic, with retries and
delayed messages waiting, and shut down the primary of an asynchronous one cleanly: nothing
confirmed was lost, and duplicates stayed within the work in flight. With replication cut off about
4 s before the kill, some 20 confirmed messages were never handled, and 25 that had been handled
were handled again: an asynchronous failover undoes acknowledgements as well as sends, so handlers
have to tolerate more duplicates than after any other failure. See
[PostgreSQL: Failover](../drivers/postgres.md#failover).

## A broker that lost its data

When the broker comes back empty (a new server on an empty disk, Redis without persistence after a
restart, `FLUSHALL`), the messages it held are gone with it; broker-kit cannot bring them back. It
does bring back the topology without help: consumers declare their topic and group again when they
reconnect, and after the first send to a missing topic fails, the next one declares it. In the stand
every message confirmed after the wipe was handled. What can still be lost silently, and why, is in
[Connection errors](../guides/jobs.md#connection-errors).
