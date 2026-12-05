---
description: How to pick a driver, and what each one supports - delays, leases, deduplication, confirms, message size and stats.
---

# Drivers

A driver connects the bus to one backend. Contracts, workers and `enqueue` calls do not change
when you switch; the options you pass are checked against the driver's capabilities (see
[Concepts](../guides/concepts.md)).

## Choosing a driver

- **You already run PostgreSQL and want the fewest moving parts:**
  [PostgreSQL](./postgres.md). It is the only driver that can enqueue inside your own transaction,
  and delays and leases are unbounded in practice. Throughput is that of a table with churn.
- **You run RabbitMQ:** [RabbitMQ](./rabbitmq.md). AMQP 1.0, native delays, retries and dead letters
  in per-group quorum queues, but no deduplication and no lease extension: the longest job must fit
  in the consumer timeout.
- **You run NATS:** [NATS JetStream](./nats.md). Server-side delays and deduplication, leases that
  can be extended. Needs NATS Server 2.12+.
- **You run Redis:** [Redis Streams](./redis.md). Needs Redis 8.4+, standalone or Cluster (one
  topic per shard); publish is confirmed when Redis accepted it, not when it is persisted.
- **Tests and local development:** [Memory](./memory.md). Nothing is persisted.

## Capabilities

|                        | Memory                           | PostgreSQL                       | RabbitMQ                             | NATS JetStream                                       | Redis Streams                    |
| ---------------------- | -------------------------------- | -------------------------------- | ------------------------------------ | ---------------------------------------------------- | -------------------------------- |
| Minimum server         | none                             | 15 (tested on 15 and 18)         | 4.4                                  | 2.12                                                 | 8.4                              |
| Client package         | none                             | `pg` 8.13+                       | `rhea` 3.0.5+                        | `@nats-io/transport-node`, `@nats-io/jetstream` 3.2+ | `redis` 6.x                      |
| Max delay              | unlimited                        | unlimited                        | 365 days                             | 7 days                                               | unlimited                        |
| Lease kind             | timer                            | timer                            | connection                           | timer                                                | timer                            |
| Max lease              | unlimited                        | 24 hours                         | `consumerTimeoutMs` (30 min default) | 12 hours                                             | unlimited                        |
| Lease extend           | yes                              | yes                              | no                                   | yes                                                  | yes                              |
| Dedup window (default) | 60 s                             | 24 hours                         | none                                 | 120 s                                                | 100 s                            |
| Publish confirm        | durable                          | durable                          | durable                              | durable                                              | accepted                         |
| Max message size       | 64 MiB                           | 64 MiB                           | 16 MiB minus 64 KiB (whole message)  | server `max_payload`, 1 MiB by default               | 16 MiB                           |
| Stats fields           | `waiting`, `inFlight`, `delayed` | `waiting`, `inFlight`, `delayed` | `waiting`                            | `waiting`, `inFlight`, `delayed`                     | `waiting`, `inFlight`, `delayed` |
| Transactional enqueue  | no                               | yes (`publishIn`)                | no                                   | no                                                   | no                               |

Notes:

- The dedup window is configurable on every driver that has one (`dedupWindowMs`). On NATS it is
  a setting of the topic's stream, which `ensure` applies: processes with different values
  overwrite each other.
- `durable` means `publish` resolves after the backend stored the message (and replicated it, if
  configured). `accepted` means the backend took it and persistence is asynchronous.
- Max lease and max delay are what `capabilities` reports; a lease or delay above them makes the
  call throw. A `connection` lease is not a timer: see [RabbitMQ](./rabbitmq.md#consumer-timeout).
- On RabbitMQ `stats` reports only `waiting`; the other counters are left out rather than guessed.
- Every driver delivers at least once.

Known gaps are collected in [Limitations](../reference/limitations.md). To support another
backend, see [Writing a driver](../guides/writing-a-driver.md).
