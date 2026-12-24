---
description: Run broker-kit on PostgreSQL with a plain pg.Pool, with transactional enqueue, LISTEN/NOTIFY wake-ups and database-clock leases.
---

# PostgreSQL driver

The PostgreSQL driver stores jobs and messages in ordinary tables. It needs no extension and no
broker to run, and it can publish inside your own transaction.

<!-- snippet: integration/stands/usage/app/drivers/postgres.ts#postgres-setup -->

```ts
import { postgres } from 'broker-kit/postgres';
import { Pool } from 'pg';

const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 10 });
const driver = postgres({ pool });
```

`pg` is an optional peer dependency. The driver only calls `pool.query` and `pool.connect`, so any
pool with the same shape works. It never ends your pool: `driver.close()` stops consumers and
releases the connection it holds for `LISTEN`. In production give the pool the timeouts and the
listeners of [Dead connections](#dead-connections): without them a restart of the database can end
the process.

## Options

Every export of `broker-kit/postgres` with its types is in the [API reference](../api/broker-kit/postgres.md#postgresoptions).

| Option           | Default         | Meaning                                                                                                                                                                                        |
| ---------------- | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pool`           | required        | A `pg.Pool`.                                                                                                                                                                                   |
| `schema`         | `broker_kit`    | Schema that holds the tables. Created by `ensure`. Letters, digits and `_`, not starting with a digit, at most 63 characters.                                                                  |
| `pollIntervalMs` | `1000`          | How often an idle consumer looks for work even without a notification. It is a safety net, not the main wake-up. While the database keeps failing, the wait doubles up to 5 s.                 |
| `dedupWindowMs`  | 24 hours        | How long a `dedupKey` is remembered.                                                                                                                                                           |
| `notify`         | `true`          | Wake consumers with `LISTEN/NOTIFY`. With `false` the driver neither listens nor notifies; see [below](#listennotify-and-pgbouncer).                                                           |
| `onError`        | `console.error` | Called with errors the `LISTEN` connection and the driver's background queries recover from (a dropped connection, for example). They never reach the bus `onError`: pass your logger to both. |

## Capabilities

| Capability        | Value                                         |
| ----------------- | --------------------------------------------- |
| `maxDelayMs`      | `Infinity` (the delay is a timestamp)         |
| `lease`           | `timer`, up to 24 hours, `extend()` supported |
| `dedup`           | `{ windowMs: dedupWindowMs }`                 |
| `confirm`         | `durable`                                     |
| `maxMessageBytes` | 64 MiB                                        |
| `stats`           | yes, exact counts                             |

`durable` holds while `synchronous_commit` is `on` (the default). With replication it means durable
on the primary, plus the replicas you made synchronous.

Availability and leases use the database clock (`now()`), so clock skew between application servers
does not matter. `notBefore` is converted with `to_timestamp`, which assumes your application clock
is roughly right.

## How jobs are stored

`ensure` creates three tables in the schema, under an advisory lock, so several processes can start
at once. Run it with a role that may create tables, or create them once in a migration by running
`ensure` as an admin. When the tables and the functions of this version are already there, `ensure`
only reads the catalog and adds the groups, so the services themselves can run with a role that
has no `CREATE` right. Such a role needs:

```sql
GRANT USAGE ON SCHEMA broker_kit TO app;
GRANT SELECT, INSERT ON broker_kit.groups TO app;
GRANT SELECT, INSERT, UPDATE, DELETE ON broker_kit.messages TO app;
GRANT SELECT, INSERT, UPDATE, DELETE ON broker_kit.dedup TO app;
```

A role that only sends needs less, see [Publishing from SQL](#publishing-from-sql). After an
upgrade of broker-kit, run the owner's `ensure` first: a new version's functions differ, and a role
without `CREATE` fails with `permission denied` until they are in place.

- `groups (topic, grp)`: every consumer group, including the `dlq` group of each dead-letter topic.
- `messages`: one row per message and group. `seq` is the identity key, `id`, `headers` (`jsonb`) and
  `body` (`bytea`) hold the payload, `attempt` counts deliveries, `visible_at` is when the row can be
  claimed, `claimed` tells a lease from a delay. The index `(topic, grp, visible_at, seq)` serves the
  claim query.
- `dedup (topic, dedup_key, expires_at)`: remembered deduplication keys. Every `postgres()` driver deletes the
  expired ones, at most once a minute: a sender when it publishes a message with a `dedupKey`, a
  consumer as it polls. Keys that `publishIn` or the SQL functions write are cleared as long as some
  broker-kit consumer runs against the schema.

Publishing copies the message into one row per group that exists for the topic at that moment, in a
single `INSERT ... SELECT`. A batch passed to `publish` is one statement, so it is atomic (a batch
over 32 MiB of bodies is split and wrapped in a transaction, still atomic). A later group does not
see earlier messages. Retries and dead letters of one group never touch another group's copy.

A message with `group` set (the core uses it to requeue a dead letter to the one group that failed
it) gets a row for that group only; if the group does not exist, nothing is inserted. `publishIn`
behaves the same way.

Consuming claims rows with `FOR UPDATE SKIP LOCKED` in one short statement that moves `visible_at`
`leaseMs` ahead and adds one to `attempt`. No transaction stays open while your handler runs, so a
slow handler cannot hold back vacuum. When a lease expires the row is claimable again by the same
query, so there is no reaper. A settle call only touches the row if its `id` and `attempt` still
match, so a late `ack` after redelivery does nothing, and neither does one that arrives after a
[failover](#failover) or a restore gave the row's `seq` to another message.

- `ack` deletes the row. This version keeps no history of completed messages.
- `retry(delayMs)` moves `visible_at` forward and clears the claim.
- `release()` makes the row visible now.
- `deadLetter()` deletes the row and inserts it into the dead-letter topic (group `dlq`) in one
  statement.

Header values must not contain the NUL character (`jsonb` rejects it).

## Transactional enqueue

`publishIn` publishes through a client you already hold in a transaction. The messages become
visible when your transaction commits and vanish if it rolls back, so a job and the business data it
belongs to are written together.

<!-- snippet: integration/stands/usage/app/drivers/postgres.ts#postgres-publish-in -->

```ts
import { publishIn } from 'broker-kit/postgres';

// Validates the payload, runs publish middleware and ensures the job's topic and group.
const message = await bus.prepare(processOrder, { orderId, total });

const client = await pool.connect();
try {
	await client.query('BEGIN');
	await client.query('INSERT INTO orders (id, total) VALUES ($1, $2)', [orderId, total]);
	await publishIn(client, [message], { schema: 'broker_kit' });
	await client.query('COMMIT');
	client.release();
} catch (error) {
	// Closes the connection, which rolls back: it may be broken, or lead to a server gone read-only.
	client.release(true);
	throw error;
}
```

`pg` reports a connection that breaks inside a transaction as an `error` event on the client as
well: set the listeners of [Dead connections](#dead-connections) on the pool, or it ends the process.

`bus.prepare` builds the message and ensures its topic (and a job's group) on the way, so a
message from `prepare` is always deliverable. A message you build yourself needs `ensure` for its
topic and groups first, `driver.ensure({ topics: [{ name, groups }] })`: without it the message
reaches no group and is dropped without an error. Pass the same `schema` as the driver:
`publishIn` cannot see the driver's options. A schema without broker-kit's tables fails
(`function <schema>._publish(...) does not exist`), but a message written to another schema that
has them, another application's for example, reaches no consumer of yours, without an error. Pass the same `dedupWindowMs` too if you changed it. Consumers are woken at commit: `NOTIFY` is delivered by
the database only after the transaction commits. That `NOTIFY` makes your commit wait for a global
lock (see [the cost of NOTIFY](#the-cost-of-notify)); when the consumers poll anyway, pass
`notify: false` to `publishIn`.

## Publishing from SQL

Services in other languages can send jobs and events into the PostgreSQL backend without
broker-kit, by calling two functions that `ensure` creates in the driver's schema. They are a
public interface; the tables are not. The examples use the default schema, `broker_kit`; with
another `schema` option, call `<schema>.enqueue` and `<schema>.publish`, and grant on that schema. Build
the schema name into the statement as an identifier (psycopg: `sql.Identifier(schema)`), never by
formatting a string. Both build a complete message (CloudEvents headers, a
UUIDv7 id, `NOTIFY` to wake consumers), so a broker-kit worker cannot tell it from one sent by
`bus.enqueue` or `bus.publish`, and validates it against the contract's schema the same way.

<!-- snippet: integration/stands/usage/app/drivers/postgres.ts#postgres-sql-enqueue -->

```ts
const { rows } = await pool.query(
	`SELECT broker_kit.enqueue(
		type => 'usage.postgres.order',
		data => $1::jsonb,
		source => 'billing-service',
		subject => 'o-3',
		dedup_key => 'order-o-3'
	) AS id`,
	[JSON.stringify({ orderId: 'o-3', total: 30 })]
);
```

```sql
broker_kit.enqueue(
  type         text,                         -- the job name: topic and ce-type
  data         jsonb,                        -- the payload, becomes the body
  source       text,                         -- ce-source, e.g. the service name
  subject      text        DEFAULT NULL,     -- ce-subject
  id           text        DEFAULT NULL,     -- ce-id; a new UUIDv7 when NULL
  run_at       timestamptz DEFAULT NULL,     -- deliver no earlier than this
  dedup_key    text        DEFAULT NULL,     -- drop a repeat of this key within dedup_window
  headers      jsonb       DEFAULT '{}',     -- more headers: traceparent, tracestate, your own
  dedup_window interval    DEFAULT '24 hours',
  notify       boolean     DEFAULT true      -- NOTIFY the consumers at commit
) RETURNS text                               -- the message id

broker_kit.publish(
  type, data, source, subject, id, run_at, dedup_key,  -- as above; type is the event type
  group_name   text        DEFAULT NULL,     -- only this subscriber group instead of all of them
  headers, dedup_window, notify              -- as above
) RETURNS text
```

`enqueue` is for jobs. Like `bus.enqueue`, it first declares the job's `default` group, so a job
sent before any worker has started waits for one. `publish` is for events: it copies the message
to every group subscribed to the topic at that moment, and with no subscribers it stores nothing,
like `bus.publish`. With `group_name` it reaches that one group, or nothing if the group does not
exist.

What the functions guarantee:

- **The same message as the library.** Headers are `ce-specversion: 1.0`, `ce-id`, `ce-source`,
  `ce-type` (equal to the topic), `ce-time` (the database clock, RFC 3339 with milliseconds),
  `ce-subject` when given, and `content-type: application/json`, plus `headers`. The body is `data`
  as UTF-8 JSON. The id is a UUIDv7 made in SQL, so PostgreSQL 15 to 17 need no extension.
- **The same delivery rules** as `driver.publish`: one statement, so it is atomic; inside your
  transaction it is delivered on commit and discarded on rollback, the same as `publishIn`.
  Dedup keys share one table with the library's, per topic.
- **Checked input, by the library's rules.** These raise an error whose message starts with
  `broker-kit:`, and nothing is stored:
  - an invalid topic or group name, a topic ending in `.dlq` or the group `dlq` (dead-letter
    topics belong to the library);
  - SQL `NULL` data, a `NULL` or empty `source`, an empty `id`, `subject` or `dedup_key`;
  - `source`, `subject`, `id` or `dedup_key` with a line break, another control character, or
    spaces at its start or end;
  - headers that are not an object of string values; a header name other than lowercase letters,
    digits, `.`, `_` and `-`; a value with a line break, a control character or spaces at its
    edges;
  - headers the function sets itself (`ce-id`, `content-type`...) or ones starting with `bk-`;
  - a `dedup_window` that is `NULL` or not positive;
  - a message over 64 MiB less 2 KiB, counting the body and every header name and value, like
    `bus.enqueue`: the 2 KiB are kept for the headers a dead letter adds.
- A duplicate `dedup_key` is dropped silently and the call still returns an id, as `bus.enqueue`
  does. If you changed the driver's `dedupWindowMs`, pass the same `dedup_window`.
- `notify => false` stores the message without `NOTIFY`. Use it when the workers run with
  `notify: false`, or when many separate transactions send at a high rate and a worker may pick the
  message up on its next poll (see [the cost of NOTIFY](#the-cost-of-notify)).

**Stability.** The function names, the parameter names and their meaning are a public contract:
within a major version parameters are only added, at the end and with a default. Call them with
named arguments (`type => ...`) past the first three. The tables may change in any release; do not
insert into them directly.

`ensure` drops the signatures of earlier versions when it adds a parameter, since PostgreSQL
cannot tell an old overload from the new one when a call leaves the new parameter out ("function
... is not unique"). An older broker-kit that runs `ensure` afterwards (a rollback, an old instance
restarting during a deploy) creates its signature again, and calls that leave out the newer
parameters fail until a current `ensure` runs. Finish a deploy before restarting old instances.

The functions run with the caller's privileges. A role that only sends needs:

```sql
GRANT USAGE ON SCHEMA broker_kit TO sender;
GRANT SELECT, INSERT ON broker_kit.groups TO sender;
GRANT SELECT (topic, grp), INSERT ON broker_kit.messages TO sender;
GRANT SELECT, INSERT, UPDATE ON broker_kit.dedup TO sender;
```

`SELECT (topic, grp)` on `messages` does not let it read payloads. From Python with psycopg 3, in
the same transaction as your own writes:

<!-- snippet: integration/stands/interop/python/postgres_billing.py#postgres-py-send -->

```py
import psycopg
from psycopg.types.json import Jsonb

# One transaction: the invoice, the job and the event are stored together or not at all.
with psycopg.connect(DATABASE_URL) as conn, conn.transaction():
    conn.execute("INSERT INTO invoices (id, total) VALUES (%s, %s)", ("inv-7", 42.0))
    job_id = conn.execute(
        "SELECT broker_kit.enqueue(%s, %s, %s, subject => %s, headers => %s)",
        (
            "email.send",
            Jsonb({"to": "ada@example.com", "template": "invoice"}),
            "billing",
            "inv-7",
            Jsonb({"traceparent": traceparent}),
        ),
    ).fetchone()[0]
    event_id = conn.execute(
        "SELECT broker_kit.publish(%s, %s, %s, subject => %s, headers => %s)",
        (
            "invoice.created",
            Jsonb({"orderId": "o-1001", "amount": 4200, "currency": "EUR"}),
            "billing",
            "o-1001",
            Jsonb({"traceparent": traceparent}),
        ),
    ).fetchone()[0]
```

The functions only send. Consuming from PostgreSQL in another language is not supported; a service
that needs to read uses one of the other brokers. In an [AsyncAPI document](../guides/asyncapi.md#broker-addresses-and-bindings)
generated with this driver, a channel's address is the `type` to pass and `x-postgres-schema` the
schema of the functions.

## LISTEN/NOTIFY and PgBouncer

When `notify` is true, the driver takes one connection from the pool for `LISTEN`. The channel is
the schema name (`broker_kit` by default), so drivers on different schemas of one database do not
wake each other. Every publish, retry, release and dead letter is followed by a `NOTIFY` whose
payload is only the schema, topic and group (far below the 8000-byte limit); consumers of that
group then claim at once, or set a timer for a message due later. If the connection drops, the driver reconnects (waiting 1 s, then twice as long after each failure, up to
5 s) and every consumer polls immediately. Polling every `pollIntervalMs` covers whatever a
notification missed.

Size the pool for it: at least one connection for `LISTEN` plus one per consumer that is claiming or
settling at the same moment.

`LISTEN` does not work through PgBouncer in transaction pooling mode, because the session that
listens is not yours. Either point the driver's pool at PostgreSQL (or a session-mode pooler)
directly, or set `notify: false`. The driver then neither listens nor notifies. Consumers rely on
polling and on an exact timer for delayed messages and expired leases, so idle latency is up to
`pollIntervalMs`. `NOTIFY` itself is harmless through a transaction pooler. The only advisory lock, taken by
`ensure`, is transaction-scoped (`pg_advisory_xact_lock`), so it is fine through a pooler as well.

### The cost of NOTIFY

PostgreSQL commits transactions that sent a `NOTIFY` one at a time: the commit takes a global lock
on the notification queue and holds it through the WAL flush. However many connections publish,
such transactions commit at about one per flush. On a host where a flush takes 7 ms, pgbench
commits 1 200 inserts per second without `pg_notify` and 217 with it.

So the driver's own statements never notify. `publish`, `retry`, `release` and `deadLetter` commit
first; then the driver sends the `NOTIFY` for the groups they touched in a statement of its own, at
most one in flight per group. Whatever commits while one is in flight is covered by the next, sent
as soon as it returns, so no wake-up is lost and a publish never waits for the lock. A consumer
hears of a message one flush after its commit, and a process that crashes in between leaves that
message to the next poll.

| Load stand, one process, worker of concurrency 20            | before (notify in the insert) | `notify: true` | `notify: false` |
| ------------------------------------------------------------ | ----------------------------- | -------------- | --------------- |
| 20 000 single `enqueue` calls, 32 at a time: published msg/s | 347                           | 3 495          | 3 421           |
| The same, handled msg/s                                      | 347                           | 2 317          | 2 147           |
| Steady 200 msg/s for 2 min: latency p50 / p99, ms            | 5 / 19                        | 5 / 12         | 22 / 480        |

The burst is now limited by handling (a claim and an ack per delivery), not by publishing. Without
`NOTIFY` a message waits for the next poll, up to `pollIntervalMs` (1000 ms here).

`publishIn` and the SQL functions run inside a transaction the driver does not own, so they notify
there, and that transaction pays for the lock at commit. When you send many messages:

- put them in one transaction, or in one `driver.publish` batch: a batch is one statement and one
  `NOTIFY` per group, and reached 32 000 msg/s in the load stand;
- or pass `notify: false` to `publishIn` (`notify => false` in SQL) and let the workers find the
  messages on their next poll, up to `pollIntervalMs` later.

## OpenTelemetry

Consumers poll the table, so with the `pg` instrumentation every poll becomes a root trace. Set
`requireParentSpan: true` on `PgInstrumentation` to keep only the queries that run inside a trace;
see [OpenTelemetry](../guides/opentelemetry.md).

## Dead connections

`pg` does not notice a connection that stops answering without being closed: a NAT gateway or load
balancer that dropped its state, a pulled cable, a frozen database host. By default it sends no TCP
keepalives and has no query timeout, so a query sent on such a connection waits forever and its
connection never goes back to the pool. The `LISTEN` connection only waits for notifications, so it
never finds out either: consumers stop being woken and fall back to `pollIntervalMs`. Set the
timeouts on the pool:

<!-- snippet: integration/stands/usage/app/drivers/postgres.ts#postgres-pool-timeouts -->

```ts
const pool = new Pool({
	connectionString: process.env.DATABASE_URL,
	max: 10,
	// A connection that goes silent (a dropped NAT entry, a pulled cable) fails instead of hanging.
	keepAlive: true,
	keepAliveInitialDelayMillis: 10_000,
	query_timeout: 30_000,
	connectionTimeoutMillis: 10_000
});
// pg also emits a broken connection as an event, on the pool while the connection is idle and on
// the client inside a transaction. Without a listener that event ends the process.
pool.on('error', (error) => console.error('postgres pool:', error.message));
pool.on('connect', (client) => client.on('error', () => {})); // the running query rejects too
const driver = postgres({ pool });
```

- `keepAlive` lets the kernel probe an idle connection, which is how the `LISTEN` connection learns
  that it is gone. The driver then reconnects it and every consumer polls once.
- `query_timeout` fails a query that got no answer, and the pool throws its connection away. Make
  it longer than the slowest query your application runs on the same pool.
- `connectionTimeoutMillis` bounds a new connection, which otherwise waits for the kernel's
  connect retries, about two minutes.
- The two listeners keep the process alive when a connection breaks, on a plain restart of the
  database too. The driver listens on the clients it borrows itself; the second listener is for your
  own transactions, such as those with `publishIn`.

In the integration stand a worker was cut off from PostgreSQL for 90 s, and the connections that
were open stayed black-holed afterwards. With these settings every dead connection was dropped
during the outage and work resumed within a second of the network coming back. Without them, jobs
were still handled through new connections, but the `LISTEN` connection never came back. A
partition that heals without losing the connections (the cable plugged back in) recovers either
way, through TCP retransmission, 15 to 20 s after the network returns with the defaults.

## Failover

When a standby is promoted, the driver carries on by itself as soon as new connections reach the
new primary: consumers claim again, the `LISTEN` connection is reopened, and sends stop failing.
Nothing has to be restarted. What it needs from the setup:

- **One address that follows the primary**: the writer endpoint of a managed service, a virtual IP
  or a proxy such as HAProxy in front of Patroni. `pg` connects to a single host; it has no
  counterpart of libpq's host list with `target_session_attrs=read-write`.
- **The timeouts and listeners of [Dead connections](#dead-connections)**, since a primary that
  loses power closes no connection.
- **The old primary kept away from clients** (fenced) once the standby is promoted. Two servers that
  both accept writes are two queues, and the driver cannot tell. Failover managers take care of this.

What survives depends on the replication:

- **Synchronous** (`synchronous_standby_names` set, `synchronous_commit` at `on`): a commit is
  confirmed once a synchronous standby has it on disk. When that standby is the one promoted, no
  confirmed message is lost, and only the work in flight is handled again.
- **Asynchronous** (the default): the commits the standby had not received are undone. Messages sent
  in that window are gone from the queue although `enqueue` resolved. Messages sent before it and
  handled in it are **back in the queue and handled again**, however many there were, with their
  attempt numbers as they were before. A `dedupKey` first used in it is forgotten. How long the
  window is depends on the replication lag at the failure: watch `pg_stat_replication`.
- **A planned switchover** loses nothing even with an asynchronous standby, as long as the standby
  is connected and streaming: a primary that shuts down cleanly first sends it everything. Check
  `pg_stat_replication` before you start.

A handler that was still running when an asynchronous failover undid its claim may finish after the
new primary gave the same message to another worker, with the same attempt number. The driver cannot
tell the two apart, so what the first handler reports (done, retry, dead letter) then applies to
the message while the second one is still at it.

While the address points at a server that is still a standby, everything that writes fails with
SQLSTATE `25006` (`cannot execute ... in a read-only transaction`, or `cannot execute LISTEN during
recovery`). Sends reject with it, and the driver reports it to its `onError` and retries with waits
of up to 5 s (or `pollIntervalMs`, when that is longer). A connection that got this answer must not go back to the pool, or the pool may keep a
connection to the old server after the address has moved. The driver closes its own; in your
transactions call `client.release(true)` after an error, as in
[Transactional enqueue](#transactional-enqueue).

The integration stand promotes a streaming standby behind a proxy in four ways: the primary killed
with replication cut off a few seconds earlier, killed with a synchronous standby, shut down
cleanly, and killed with the promotion 10 s late. The results are in
[Failure guarantees](../reference/failure-guarantees.md#broker-failover). Patroni, managed services
and a failover behind PgBouncer have not been tested.

## Retention and vacuum

A queue table has high churn: every delivery updates a row and every ack deletes one. Dead tuples
pile up between autovacuum runs, and one long transaction anywhere in the database (a report, a
forgotten `BEGIN`) stops vacuum from removing them, even rows that were committed long before.

- The driver creates `messages` with a lower autovacuum threshold than the default. Raise
  autovacuum aggressiveness further for heavy queues, for example a smaller
  `autovacuum_vacuum_cost_delay` on that table.
- Keep transactions short in the database that holds the queue, and set
  `idle_in_transaction_session_timeout`.
- Acked rows are deleted, so the table holds only pending, delayed and in-flight work. A backlog
  that grows without bound is the usual cause of slow claims.
- Expired `dedup` rows are removed in batches of 1000, at most once a minute per driver (see
  [How jobs are stored](#how-jobs-are-stored)), and a repeated key reuses its row.
- Fan-out stores one row per group. Storage and write volume grow with the number of groups.

## Limits

- Bodies up to 64 MiB; bodies travel as hex text in the insert, so a very large message needs a few
  times its size in memory while publishing. Keep messages far smaller in practice.
- One row per group per message: ordering is by availability time, not strict FIFO under retries.
- No completed-job history, no priorities, no cron. A failed message is retried or dead-lettered by
  the core, and the dead letter is an ordinary topic you can read.
- `leaseMs` up to 24 hours.
- PostgreSQL 15 or newer: the integration stand runs the conformance suite on 15, the oldest
  release still supported upstream, and on 18. Older releases are not tested.
