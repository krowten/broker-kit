---
description: How broker-kit differs from BullMQ, the most used job queue for Node, and when to pick which.
---

# Compared with BullMQ

[BullMQ](https://docs.bullmq.io) is the most used job queue for Node. If your jobs live in Redis
and stay inside TypeScript and Python, it is the mature choice. broker-kit starts from a different
question: one API over the broker you already run, with messages other languages can read.

## At a glance

|                                      | BullMQ                                                 | broker-kit                                                                                                                |
| ------------------------------------ | ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| Backends                             | Redis and compatible servers (Valkey, Dragonfly)       | PostgreSQL, RabbitMQ, NATS JetStream, Redis Streams, in-memory                                                            |
| What it moves                        | Jobs                                                   | Jobs, and events fanned out to consumer groups                                                                            |
| Wire format                          | BullMQ's own layout of Redis keys                      | CloudEvents 1.0 binary mode: plain headers and a JSON body                                                                |
| Other languages                      | A BullMQ port for Python, Elixir and PHP               | Any language with a client for the broker and a CloudEvents parser                                                        |
| Payload validation                   | Up to you                                              | Any Standard Schema library (Zod, Valibot, [TypeBox](https://krowten.github.io/typebox-standard-schema/)...) on both ends |
| Tracing                              | OpenTelemetry through the `bullmq-otel` package        | OpenTelemetry built in, W3C `traceparent` in every traced message                                                         |
| Contract documents                   | —                                                      | AsyncAPI 3.0 generated from the job and event definitions                                                                 |
| Retries and dead letters             | Retries with backoff; failed jobs stay in a failed set | Retries with backoff; a dead-letter topic per group, with requeue                                                         |
| Delays                               | Yes                                                    | Yes, native where the broker has them                                                                                     |
| Cron, priorities, rate limits, flows | Yes                                                    | Not yet                                                                                                                   |
| Job results and progress             | Yes                                                    | No: handlers return nothing                                                                                               |
| Dashboards                           | Bull Board, Taskforce.sh                               | Not yet                                                                                                                   |
| Maturity                             | Years in production                                    | First release (0.x), tested against real brokers and their failures in CI                                                 |

## When BullMQ fits better

- You run Redis anyway and only need background jobs.
- You need what broker-kit does not have yet: cron schedules, priorities, rate limits, parent and
  child jobs, progress reporting, return values, a dashboard.
- You want a library with a long production record.

## When broker-kit fits better

- Your messages already go through PostgreSQL, RabbitMQ or NATS and you do not want a Redis just
  for jobs. With PostgreSQL, a job can be enqueued in the same transaction as the data it is about.
- Services in other languages publish or consume the same messages. A CloudEvents message is
  readable with the broker's own client and no broker-kit port.
- You need events delivered to several services, each with its own retries and dead letters, not
  only jobs for one worker pool.
- You want the payload checked against a schema on both sides, and the message contracts written
  down as an AsyncAPI document.

## Moving between them

The models are close: a BullMQ queue maps to a broker-kit job, `Queue.add` to `bus.enqueue` and a
`Worker` to `bus.work`. `delay` becomes `delayMs` and `jobId` deduplication becomes `dedupKey` (on
drivers that deduplicate). `attempts` and `backoff`, set per job in BullMQ, are worker options here
(`maxAttempts`, `backoff`). There is no equivalent for return values or progress. The data in Redis is not compatible: drain one
queue before you switch.
