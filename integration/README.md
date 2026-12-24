# integration

broker-kit's integration stand: the library **as a stranger installs it**, on **Node first**,
against **real brokers** that restart, stall and get killed.

The rest of the repository cannot test this from the inside. There, imports resolve to the sources,
the package is a workspace symlink and every test runs on Bun. This directory is not a workspace
member: each stand installs the packed tarball with npm into a directory of its own and runs it the
way an application would.

**Node is the primary target.** Every stand runs on Node; Bun and Deno are extra columns where a
stand says so. Bun stays the package manager and the runner of the tooling here.

**Everything runs in containers.** npm, `tsc`, every runtime and every broker come from pinned
images, so a run does not depend on what the host has installed and a version matrix is a list of
image tags. The host needs Bun (to start the runner) and Docker.

## Stands

One question per stand, so a failure names its own cause.

| Stand        | The question it answers                                                    | Services                     | Status |
| ------------ | -------------------------------------------------------------------------- | ---------------------------- | ------ |
| `install`    | Does the tarball install, load and type-check the way a consumer uses it?  | —                            | built  |
| `drivers`    | Does every driver pass the conformance suite from the installed package?   | every broker, min and latest | built  |
| `resilience` | Is anything lost or doubled when a broker restarts or a worker dies?       | every broker, PgBouncer      | built  |
| `usage`      | Does the code the documentation shows run, and do its claims hold?         | every broker                 | built  |
| `interop`    | Can a Python or Go service exchange CloudEvents with us over every broker? | every broker                 | built  |
| `app`        | Does a realistic multi-service app work on every broker, traces included?  | every broker, OTel Collector | built  |
| `load`       | Does anything leak or fall off a cliff under sustained load?               | every broker, one at a time  | built  |

### install

Runs without services in about a minute (the bundler steps add well under a minute); the one stand worth running on every push. npm, attw,
publint and `tsc` run in `node:24-alpine`; the runtimes are `node:22.17-alpine` (the lowest `engines` allows),
`node:24-alpine`, `node:26-alpine`, `oven/bun:1.4-alpine` and `denoland/deno:alpine-2.9.8`.

- `attw --profile esm-only` over the tarball: every subpath resolves to JavaScript and declarations
  under `node16` and `bundler`. broker-kit is ESM only, so the CommonJS and `node10` columns are
  ignored.
- `publint --strict` over the tarball: `package.json` fields, `exports` targets and the published
  files are what npm and bundlers expect.
- **Minimal install** (`broker-kit` and `@opentelemetry/api`, no broker client): every subpath whose
  client is an optional peer loads anyway, the in-memory driver runs a job end to end, both through
  `import` and through `require()` (Node's `require(esm)`), on every Node image.
- **Full install** (every peer, as the driver pages tell users to install them): every subpath
  loads on every Node image, on Bun and on Deno, and `tsc` checks a file
  that uses every subpath with real clients, under `module: nodenext` and under
  `moduleResolution: bundler`, with `skipLibCheck: false` so our declarations are checked too.

- **Bundlers** (`esbuild@0.28.2`, `vite@8.3.8`, installed with every peer): a consumer that imports
  every subpath, runs the in-memory roundtrip and builds each driver with its real client
  (`pg`, `rhea`, `redis`, `@nats-io/*`; nothing connects) is bundled and the bundle runs on Node.
  esbuild: ESM with dependencies bundled (on Node 22.17 and 24), ESM with dependencies external,
  CommonJS with dependencies bundled. Vite SSR build: dependencies external (the default) and
  bundled (`ssr.noExternal`). An ESM bundle with CommonJS dependencies inside needs a `createRequire`
  banner, as with any esbuild ESM bundle; without it the NATS client's `nkeys` fails with "Dynamic
  require is not supported", so the stand builds with the banner.
- **Tree-shaking**: a bundle of `createBus` and `broker-kit/memory` only must run and must contain
  none of the other drivers, their clients, `asyncapi` or `conformance` (a distinctive string of
  each is searched for). The stand prints the sizes: about 2.6 MiB for every subpath with the clients
  bundled, about 66 KiB for memory only.
- Next.js is not covered: its server bundle is webpack or Turbopack on top of the same ESM
  packages, and a build costs minutes and hundreds of megabytes for little extra signal.

### drivers

The conformance suite as a driver author runs it: `conformanceScenarios` imported from
`broker-kit/conformance` of the installed tarball, run by a plain loop on Node 24
(`node:24-alpine`), against each driver. Its own compose project, `bk-drivers`, publishes no host
ports. Brokers start one at a time and are removed after their run.

| Driver     | Lowest broker, lowest clients                                       | Latest broker, latest clients     |
| ---------- | ------------------------------------------------------------------- | --------------------------------- |
| PostgreSQL | `postgres:15`, `pg` 8.13.0                                          | `postgres:18`, `pg` 8             |
| RabbitMQ   | `rabbitmq:4.4-management`, `rhea` 3.0.5                             | `rabbitmq:4-management`, `rhea` 3 |
| NATS       | `nats:2.12-alpine`, `@nats-io/transport-node` and `jetstream` 3.2.0 | `nats:2-alpine`, `@nats-io/*` 3   |
| Redis      | `redis:8.4`, `redis` 6.0.0                                          | `redis:8`, `redis` 6              |

- PostgreSQL 15 is the oldest release still supported upstream (14 reached end of life on
  2026-11-12) and passes the whole suite; it is the documented minimum.
- The stand found that NATS clients before 3.2.0 drop the schedule of a message silently, so
  `notBefore` never fires; the peer range is `^3.2.0` since.
- The stand found that rhea before 3.0.5 encodes the annotations of the `modified` outcome with
  string keys, which RabbitMQ ignores: retry delays and dead letters break. The peer range is
  `^3.0.5`.
- Each driver prints one line: broker image, then passed, failed and skipped scenarios. RabbitMQ
  skips 5 scenarios by capability. `DRIVERS=nats,redis bun run stand drivers` runs part of the
  matrix.

Later: Bun and Deno as runtimes, the full cross product of broker and client versions.

### resilience

Runs in about 3 hours 15 minutes (124 scenarios); `DRIVERS` runs one column at a time, and CI
runs it as six parallel jobs: one per driver column, `pgbouncer` included, and one for the five
cluster and replica columns. Its own compose project, `bk-resilience` (`stands/resilience/compose.yaml`),
holds the same broker images and settings as the root `compose.yaml` plus PgBouncer
(`edoburu/pgbouncer:v1.26.1-p0`, transaction pooling) and Toxiproxy (`ghcr.io/shopify/toxiproxy:2.13.0`,
one proxy per broker on the broker's own port, `stands/resilience/toxiproxy.json`). It publishes no
host ports, so it does not collide with the dev services. Workers and producers are containers on
that project's network running `app/app.mjs` from the tarball installed with npm: `node:24-alpine`,
and for the workers of two scenarios `oven/bun:1.4-alpine` and `denoland/deno:alpine-2.9.8`.

The columns are the four drivers plus `pgbouncer` (the PostgreSQL driver through PgBouncer with
`notify: false` and a 500 ms poll, as its page prescribes) and five that run only their own
scenarios: `nats-cluster` (three `nats:2.15-alpine` nodes with JetStream, the driver with
`replicas: 3`), `rabbitmq-cluster` (three `rabbitmq:4.4-management` nodes, quorum queues with three
replicas; the client connects to the next node each time the driver reconnects), `redis-replica`
(a primary and a replica, reached through a Toxiproxy proxy on 6380 the way a managed service's
endpoint is reached), `postgres-replica` (a primary and a streaming standby behind a proxy on 5433,
replaced by a fresh pair before every scenario) and `redis-cluster` (a three-node Redis Cluster in one container, as in the
root `compose.yaml`). The single NATS server has a 128 MB JetStream storage limit, which the
overflow scenario fills. PgBouncer runs every scenario but the runtime ones; its network scenarios go through a
Toxiproxy proxy on 6432. Clients use the options the driver pages prescribe against dead
connections; `CLIENT_DEFAULTS=1` runs them with their library defaults instead. Every column gets
its own job name, so a failed scenario cannot leave work for the next column on the same database.

For every column and scenario, a worker runs `bus.work` on one job (concurrency 5, `leaseMs` 5 s) and
a producer enqueues 300 jobs with a unique id, one every 10 ms, retrying an enqueue that fails. A
handler sleeps 10 to 100 ms and then appends `id attempt worker ok|fail start end messageId` to a
file in a mounted directory, outside the broker. Once a third of the jobs is handled, the stand
breaks something:

- **broker-restart**: `docker compose restart` of the broker;
- **broker-pause**: `docker compose pause` for 10 s, then `unpause`;
- **broker-freeze**: the same for 40 s, longer than every client's heartbeat, so each client must
  notice the dead connection, report it and reconnect;
- **broker-down-start**: the broker is stopped before the worker and the producer start and started
  20 s later; neither process may exit, and work must start on its own;
- **worker-sigkill**: the worker killed with `SIGKILL`, a fresh one started;
- **worker-sigterm**: `SIGTERM`, on which the worker runs `bus.close()`; it must exit with 0 within
  20 s, then a fresh one is started;
- **two-workers**: two worker processes on the same job from the start, nothing broken;
- **retries**: some jobs fail on purpose. By id, 30 % fail once, 20 % twice, 10 % always (4 attempts,
  then the dead letter), the rest never. The backoff is attempt × 3 s, without jitter, and the
  worker also reads the dead-letter topic. Nothing is broken;
- **retries-restart**: the same with a broker restart in the middle, so retries that are waiting out
  their delay live through it (this is where NATS delayed `nak` across a server restart is checked);
- **net-cut**: the worker reaches the broker through Toxiproxy (the producer does not), and the proxy
  is disabled for 10 s, which closes every open connection and refuses new ones;
- **net-latency**: the same proxy adds 1.5 s ± 0.5 s each way for 15 s, longer than half a lease;
- **bun-broker-restart**, **deno-broker-restart**: broker-restart with the worker on Bun and on Deno;
- **net-partition**: a silent partition between the worker and its broker for 90 s: nftables in the
  worker's network namespace drops every packet either way, so no reset or FIN arrives, then the
  rule is lifted and TCP retransmits what was held (a cable plugged back in). Toxiproxy cannot do
  this: it discards the bytes it holds and its own kernel keeps answering keepalives;
- **net-stale**: the same, but afterwards only new connections work and the ones that were open stay
  black-holed, like a NAT or load balancer that lost their state; a client that never notices on its
  own hangs;
- **producer-net-cut**, **producer-net-partition**: the producer reaches the broker through
  Toxiproxy, which is disabled for 10 s, or the producer alone is cut off silently for 60 s. The
  producer is paced at 100 ms per job here, so it is still sending when the fault hits;
- **close-pause**, **close-partition**: the broker is frozen, or w1 is cut off silently, and 3 s
  later w1 gets `SIGTERM`; its `bus.close()` must return within `shutdownTimeoutMs` (10 s) plus
  5 s. Then the outage ends and a fresh worker takes over;
- **overflow** (RabbitMQ, NATS, Redis): for 40 s the broker refuses writes, and at least one enqueue
  must fail in that time. RabbitMQ gets a disk alarm (a free-disk limit of 1 000 000 GB, above any real disk), so its
  sends wait for `publishTimeoutMs` (30 s) and fail; Redis gets `maxmemory 1` (`noeviction`); NATS
  gets a ballast stream that fills its storage limit. PostgreSQL is left out: out of disk, the
  server stops on its own (see `docs/reference/limitations.md`), and what follows is a restart,
  which broker-restart covers;
- **clock-skew**: the retry scenario with the worker's clock 30 s behind the brokers' and the
  producer's 30 s ahead (libfaketime). On PostgreSQL and Redis, which take delays and leases from
  the broker's clock, no retry may come early; on RabbitMQ and NATS, which hand the broker an
  absolute time from the worker's clock, retries come at once, and are counted;
- **broker-wipe**: the broker is replaced by an empty one (container and volumes removed, a new one
  started). What it held is lost and counted; every id confirmed afterwards must be handled, so the
  driver has to declare its topology again on its own;
- **broker-flush** (`redis` only): `FLUSHALL` with the connections open;
- **failover** (`redis-replica` only): the primary is killed, the replica promoted
  (`REPLICAOF NO ONE`) and the proxy pointed at it. Replication is asynchronous, so the line counts
  what the primary had confirmed and the replica never got, without failing on it;
- **failover-async** (`postgres-replica` only): the standby stops receiving, the primary goes on confirming for
  about 3 s and every process of it is killed, the standby is promoted (`pg_promote()`) and the
  proxy pointed at it. The worker is paused for a second before each of the two moments, so there
  is a backlog whose acknowledgements are undone and one that is lost. The line counts both and
  fails when either is zero. Messages from before the replication stopped and after the takeover
  are held to the usual checks;
- **failover-sync** (`postgres-replica` only): the retry scenario, with jobs scheduled 20 s ahead,
  on a synchronous standby; the primary is killed. Nothing may be lost;
- **switchover** (`postgres-replica` only): the primary shuts down cleanly (`pg_ctl stop -m fast`)
  and the asynchronous standby takes over. Nothing may be lost;
- **failover-late** (`postgres-replica` only): the primary is killed and the proxy points at the
  synchronous standby 10 s before it is promoted. At least one send must be refused as read-only,
  and nothing may be lost. This one and switchover also pause the worker for a second first;
- **pooler-restart** (`pgbouncer` only): `docker compose restart` of PgBouncer itself;
- **leader-kill**, **leader-restart** (both cluster columns), **meta-leader-kill** (`nats-cluster`
  only): SIGKILL or SIGTERM of the node that leads the job's stream (or the meta group), found
  through `/jsz`, or the job's quorum queue, found through `rabbitmqctl list_queues`; it is started
  again 5 s later, and the line names the node, what else it led and the new leader;
- **retries-stream-kill** (both cluster columns), **retries-consumer-kill** (`nats-cluster` only):
  retries with the stream's (the queue's) or the group consumer's leader killed; the producer also
  schedules the ids ending in 9 with `at` 20 s ahead, and none may run before its time.

The checks hold the library to the guarantees of `docs/reference/failure-guarantees.md`. The
scenario passes when, within 90 s of the fault, every id the producer got a confirmation for
was handled at least once (or dead-lettered, for the jobs that always fail), `bus.stats` shows
nothing waiting, in flight or delayed (RabbitMQ reports waiting only), every worker that was not
stopped on purpose is still running, and one more job enqueued into the idle queue afterwards is
handled within 3 s. Besides:

- no message id is handled successfully more often than the work in flight allows: in all, at most
  5 (a worker's concurrency) times the number of workers, or 10 (the default prefetch) on RabbitMQ,
  where the acknowledgements of buffered messages die with a connection that dropped unnoticed;
- the first job after the fault ended (the broker healthy again, the network back) starts within
  30 s;
- every enqueue that failed failed within 35 s, on its own: the producer stops waiting at 60 s, and
  writes each failed try with its duration to `failed.log`. The Redis producer runs with
  `disableOfflineQueue`, as the driver page suggests for a sender that must not wait out an outage;
- where the fault breaks a connection (restarts, cuts, partitions, the freeze, the wipe), the log
  of the process it hits shows at least one error after it: the driver's or the client's error
  handler, the bus `onError`, or a failed enqueue. PostgreSQL runs with `LISTEN/NOTIFY` on and a 60 s poll interval, so that last
  job is picked up in time only if the `LISTEN` connection came back after the restart or the cut.
  For the long faults the deadline is 90 s after the lift, and the line reports how long after the
  lift the first job ran. Duplicates by job id are reported as a count: a failed enqueue may have
  landed before the producer sent the job again.

The retry scenarios also check the attempt contract per message id: the attempt never goes back; a
message that ended on attempt k was seen at 1..k; no retry starts before its delay; and the dead
letters are exactly the always-failing jobs, once each, with reason `max-attempts` after 4
attempts. Around the outage two things are allowed and counted: a retry that comes early because
its `retry` call failed with the connection, and an attempt lost with the connection before it
reached the handler. A message id that shows one attempt twice has two copies, which is a failure on
every driver: RabbitMQ settles retries and dead letters with one disposition each, so it keeps no
copies either. Each scenario's logs and container output stay in
`.work/resilience/runs/<column>-<scenario>/`.

Set `DRIVERS` (`postgres`, `rabbitmq`, `nats`, `redis`, `pgbouncer`, `nats-cluster`,
`rabbitmq-cluster`, `redis-replica`, `postgres-replica`, `redis-cluster`) and `SCENARIOS` (comma-separated) to run part
of the matrix:

```sh
DRIVERS=nats SCENARIOS=retries-restart bun run stand resilience
```

Later:

- a Redis Cluster primary failing over or a slot moving while consumers run;
- PostgreSQL failing over behind PgBouncer, or under Patroni;
- Bun and Deno for the other scenarios.

### usage

Small TypeScript programs (Node 24 runs `.ts` directly, so only erasable syntax) that use the
library the way the documentation shows. Each one asserts its outcome with `node:assert`; the
program's exit code is the verdict. `stands/usage/app/` holds one file per documentation page
(`jobs.ts`, `events.ts`, `retries.ts`, `testing/`, `opentelemetry.ts`, `asyncapi/`, `drivers/`...)
and `background-jobs.ts`, a PostgreSQL walk-through: worker retries and backoff, a job that fails
once, a dead letter, a delayed job, a job enqueued in a transaction (committed and rolled back),
and the requeue of the dead letter.

Its own compose project, `bk-usage`, runs PostgreSQL, RabbitMQ, NATS and Redis in one network
namespace and publishes no host ports, so the programs reach every broker on `localhost` and its
default port, exactly as the snippets write it. The PostgreSQL database is recreated before every
program. The packed tarball and every peer are installed with npm into `.work/usage/app`, and each
program runs in `node:24-alpine`.

**Code in the documentation comes from here.** A fragment a page shows sits between
`// #region <name>` and `// #endregion` (Python: `# region <name>` / `# endregion`), names in
kebab-case and unique per file, with no test scaffolding inside. The page's code block is that
region copied verbatim, with the common indentation removed, under a comment naming it:
`<!-- snippet: integration/stands/usage/app/jobs.ts#jobs-define -->`. To add or change an example,
change the region here, make the stand pass, then copy it.

Not covered: the `bun:test` and Vitest variants of the conformance snippet in "Writing a driver",
metrics (the OpenTelemetry stand part checks spans only) and type-checking of the programs.

### interop

The promise that services in other languages take part, with nothing from broker-kit in them and
every name taken from the AsyncAPI documents the TypeScript side generates. Its own compose project,
`bk-interop`, runs RabbitMQ, NATS, Redis and PostgreSQL (the images of the root `compose.yaml`) and
publishes no host ports; every service is a container on that network.

1. `ts/contract.ts` (Node 24, the tarball installed with npm) creates the topology the `orders`
   service needs (the topic it publishes, the groups it reads replies with) and writes one AsyncAPI
   document per broker with `generateAsyncApi({ driver })` into a shared directory. The documents
   list every group of the system, so each outside service finds its queue or consumer name there.
2. The outside services start, read their document and create their own groups:
   - RabbitMQ: `shipping` on `pika` (AMQP 0-9-1), `billing` on `rabbitmq-amqp-python-client`
     (AMQP 1.0), `payments` in Go (amqp091-go for the topology and reading, the CloudEvents Go SDK's
     AMQP binding over go-amqp 0.17 for sending);
   - NATS JetStream: `shipping` on `nats-py`, `payments` in Go (nats.go's `jetstream` with the SDK's
     NATS binding for the encoding);
   - Redis Streams: `shipping` on `redis-py`, `payments` in Go on `go-redis`;
   - PostgreSQL: `billing` on `psycopg` enqueues the job `email.send` and publishes
     `invoice.created` through `broker_kit.enqueue` and `broker_kit.publish` in one transaction,
     with a `traceparent` of its own.
3. `ts/orders.ts` publishes `order.placed` twice on RabbitMQ, NATS and Redis inside an OpenTelemetry
   span; every outside service answers each order (`shipment.created`, `invoice.created`,
   `payment.captured`), copying the `traceparent`. On PostgreSQL a broker-kit worker and subscriber
   handle the job and the event.
4. `ts/frameworks.ts` runs the FastStream and Watermill recipes on RabbitMQ, NATS and Redis:
   broker-kit drivers with the key prefixes `fs` and `wm` (on Redis with the recipes' `entryFormat`,
   `ts/frameworks/*.ts`), one Python `shipping` process on FastStream 0.7.9 with a broker for each,
   and a Go `payments` per broker on Watermill 1.5.3 (watermill-amqp 3.1.0, watermill-nats 2.2.0,
   watermill-redisstream 1.4.5). It checks that each answers two orders with the order's subject
   carried over and, on Redis, that the orders in the stream are in the library's layout and that
   `XTRIM ... MAXLEN 0 ACKED` clears what every group acknowledged (both libraries acknowledge with
   `XACK`, which keeps the entry). Both services fail the first delivery of every message once (a
   FastStream middleware, a Watermill subscriber wrapper, outside the code the recipes show), so an
   answer also proves the recipe's settings bring a failed message back on every broker. Its AsyncAPI
   documents (`<broker>-<library>.json`) come from `node frameworks.ts contract`, run before the
   services start.

Each side writes down what it got: the outside services every message received and sent as it was
on the wire, the TypeScript side what each handler got (through a bus middleware) and, on RabbitMQ,
what a raw rhea receiver on a queue of its own per topic saw. The stand asserts, for every message in
both directions, the CloudEvents attributes under each broker's names (`cloudEvents_*` and
`cloudEvents:*` on RabbitMQ, `ce-*` on NATS and in Redis's `headers` field), type, source, id, subject,
time, `content-type`, `traceparent` (the order's trace id everywhere) and body, and that a broker-kit
handler got each reply with the same id. The Python image (every client, with `python-qpid-proton`
built from source) is built from `stands/interop/python`, the Go image (`golang:1.27.4-alpine3.23`,
modules downloaded in the build) from `stands/interop/go`. The fragments the "Other languages" guide,
the PostgreSQL driver page and the FastStream and Watermill recipes show are marked with regions.

The stand found two gaps of the CloudEvents Go SDK (2.16.2) that the guide documents: its AMQP
binding reads only `cloudEvents:` attribute names, so it does not recognise broker-kit's
`cloudEvents_` ones, and its NATS binding writes the content type as `ce-datacontenttype` (as the
binding says) while broker-kit's NATS driver uses `content-type`. The Go service reads AMQP attributes
itself and adds a `content-type` header on NATS.

Later: Bun and Deno for the TypeScript side, a broker-kit consumer reading what a CloudEvents SDK
sends unchanged on NATS if the driver comes to accept `ce-datacontenttype`, and validating the documents
with `@asyncapi/parser` inside the stand (the package's tests do it today).

### app

A small shop used the way a team would, on each broker in turn, in about 2 minutes. Its own compose
project, `bk-app`, holds PostgreSQL (the shop's database, and the broker on that column), the
broker, and an OpenTelemetry Collector (`otel/opentelemetry-collector-contrib:0.165.0`) whose file
exporter writes spans and metrics as OTLP JSON lines into `.work/app/runs/<driver>/otel/`. No host
ports. Every service is its own `node:24-alpine` container running `app/shop.mjs` from the tarball
installed with npm, under the OpenTelemetry Node SDK (`@opentelemetry/sdk-node` with the http and pg
instrumentations, OTLP over HTTP, loaded with `node --import ./telemetry.mjs`):

- `api`: plain `node:http`. `POST /orders` stores the order and enqueues
  `order.confirmation-email` and publishes `order.placed`; on PostgreSQL all three in one
  transaction (`prepare` + `publishIn`), elsewhere the insert first and the sends after it. Admin
  endpoints count dead letters, requeue them with `onLetter`, and read invalid ones away;
- `worker`: `bus.work` with a zod schema and a fake mailer that fails once for some addresses and
  always for others (until a new deploy fixes it);
- `billing` and `analytics`: two groups on `order.placed`, each with its own planned failures;
  billing writes an invoice row.

The services write every handler run to a mounted directory; the stand asserts on those files, the
shop's tables, `bus.stats` and the Collector's output:

- **happy-path**: 20 orders over HTTP; every email sent once, an invoice and an analytics run per
  order, each group retrying only its own failures, every queue empty afterwards;
- **one-trace**: the `POST /orders` server span is the parent of the `send` (`create` on
  PostgreSQL) spans, every `process` span of worker, billing and analytics is their child in the same
  trace, failed attempts are separate ERROR spans, pg spans sit where they belong, the attributes,
  schema URL and metrics (with units) of the OpenTelemetry guide arrive;
- **dead-letters**: mail that always fails ends in the dead-letter topic with `max-attempts` after 3
  attempts; a worker with the fix is deployed, the admin requeue reports each letter and the emails
  go out at attempt 1;
- **rolling-deploy**: while 200 orders come in, a new worker starts and the old one gets SIGTERM; it
  must exit 0 within `shutdownTimeoutMs`, nothing may be lost, at most 5 duplicates;
- **transaction** (PostgreSQL): a repeated order id fails its insert after `publishIn`; the rollback
  takes the job and the event with it;
- **validation**: an invalid job and event sent raw through the driver are dead-lettered as
  `invalid-message` in all three groups without reaching a handler, with an ERROR `process` span in
  a trace of its own, while other orders keep flowing.

The stand found that a PostgreSQL consumer with the pg instrumentation turns every poll into a root
trace (about two a second per idle consumer); `requireParentSpan: true` on `PgInstrumentation`
keeps them out.

`DRIVERS=redis SCENARIOS=one-trace bun run stand app` runs part of the matrix. Container output stays
in `.work/app/runs/<driver>/`.

### load

Runs in about 56 minutes with the default soak. Its own compose project, `bk-load`
(`stands/load/compose.yaml`), runs the broker images and settings of the root `compose.yaml` and
publishes no host ports. PostgreSQL also preloads `pg_stat_statements`, so the stand can count the
driver's queries. Brokers start one at a time and are removed after their run. One Node process
per run (`node:24-alpine`, `app/load.mjs` against the tarball installed with npm) holds a
producer bus and a worker bus. Each bus has its own driver over its own clients; for the in-memory
driver, the baseline, both drivers share one server. The package name is read from the tarball.

Per driver (`memory`, `postgres`, `rabbitmq`, `nats`, `redis`):

- **Throughput**: 20 000 small jobs, sent by 32 concurrent `enqueue` calls to a worker of
  concurrency 20. Two more runs: `batch`, which builds 100 messages with `bus.prepare` and sends
  them with one `driver.publish`, and `fanout`, which publishes 20 000 events to three subscriber
  groups. Each run reports messages per second published and handled, and percentiles of
  end-to-end latency from the enqueue to the handler start. Under a burst that latency is mostly
  time spent waiting in the backlog. The numbers are printed, not asserted: they depend on the
  machine.
- **Soak**: 200 msg/s for `SOAK_MINUTES` (default 10). 10 % of the jobs fail once and 2 % always
  fail; those are dead-lettered after 3 attempts and read back from the dead-letter topic.
  Halfway through, the producer pauses until everything has settled, and the worker bus is closed
  and created again over the same clients, as an app does on a config reload. Every 5 s the stand
  samples RSS, the heap after a forced GC, `process.getActiveResourcesInfo()` by type, and the
  broker's own counts: PostgreSQL connections and `LISTEN` sessions, RabbitMQ connections, channels
  and consumers from the management API, NATS connections, subscriptions and JetStream consumers,
  Redis clients and consumer-group consumers. It also takes five idle samples just before the
  restart and five at the end.

The soak passes when:

- every job is handled, or dead-lettered if it always fails, nothing else is dead-lettered,
  nothing runs more than `maxAttempts` times, and `bus.stats` shows nothing left;
- after the restart, the heap grows less than 1 MB/min. At 200 msg/s that is about 85 bytes kept
  per message, well above the noise of a heap measured after a full GC;
- no resource type or broker count keeps growing: in the last quarter of the run, the lowest value
  is not above the highest value of the third quarter;
- at rest, resources and broker counts after the run are no higher than before the restart, so
  the old bus left no timer, socket, connection, consumer or `LISTEN` session behind. Idle
  connections of the `pg` pool are left out of these counts: the pool keeps each for 10 s after its
  last query, so their number follows the app's recent concurrency, not the bus;
- there are no unhandled rejections and at most 5 `onError` calls, since nothing is broken;
- every process exits on its own within 10 s of closing everything. If it does not, the line
  lists the resources still open.

RSS is reported but not asserted. With a forced GC every 5 s, RSS rises for the whole run even
though the heap after GC and `external` stay flat. The bare in-memory driver shows the same rise,
on glibc as well as musl, so it does not depend on any broker. Without the forced GC, RSS follows
the committed V8 heap and levels off around 200 MB.

`.work/load/results.json` and `results.md` hold every run's numbers and verdicts, and
`.work/load/runs/<driver>/` holds the soak samples and each process's output. The runner clears
`.work/load` on the next run, so keep a copy of a result you want to compare against. Results so
far:

- PostgreSQL published about 350 single messages per second at any concurrency (32 000 per second
  in batches) while every publish ran `pg_notify` in its own transaction: PostgreSQL commits
  transactions that notify one at a time, through the WAL flush. pgbench on the same host: 1 200
  commits per second without `pg_notify`, 217 with it. The driver now notifies after the commit,
  one `NOTIFY` in flight per group, and not at all with `notify: false`: 3 500 single publishes per
  second and 2 300 handled (now the limit: a claim and an ack per delivery), soak latency p50 5 ms
  and p99 12 ms (before: 5 and 19). With `PG_NOTIFY=false` the soak's p99 is 480 ms, the poll
  interval. Under the soak the driver runs 1.9 claim and 1.0 next-wake queries per delivery with
  `notify`, 0.8 and 0.3 without. At rest, each consumer runs one of each per second
  (`pollIntervalMs`).
- RabbitMQ handled at most about 37 messages per second per unit of concurrency, however fast the
  handler was, while each consumer granted credit equal to its concurrency: every delivery waited
  for its settle and the next credit to pass through the quorum queue's Raft log (7 ms per cycle on
  an idle broker, 27 ms while the producer kept it busy; 0.1 ms on a classic queue). Handled msg/s
  at concurrency 20 by `PREFETCH`: 726 at 20, 1 330 at 40 (the default, twice the concurrency),
  2 707 at 200, which keeps up with the producer (single-publish latency p50 12 ms instead of
  10.7 s).

`PREFETCH` (RabbitMQ `prefetch`) and `PG_NOTIFY` (PostgreSQL `notify`, default `true`) set driver
options for a comparison run:

```sh
DRIVERS=postgres,redis SOAK_MINUTES=30 bun run stand load
DRIVERS=rabbitmq SOAK_MINUTES=2 PREFETCH=200 bun run stand load
```

Later: a soak with a broker restart in the middle; Bun and Deno as runtimes; a run log that keeps
results across runs.

## Not here

Unit tests, the conformance suite against the sources and the in-package e2e test live in
`packages/broker-kit` and run on every change. A test of the code's behaviour stays in the package; a
test of the artefact, a runtime or a broker that misbehaves belongs here.

## Running it

Needs Bun and Docker.

```sh
bun install
bun run stand install            # one stand
bun run stand install drivers    # several
```

The runner builds and packs `packages/broker-kit` into `.work/` and runs each stand against that
tarball. A stand that needs services starts them under its own compose project and removes them,
volumes included, when it ends; every service keeps `restart: "no"`.

CI runs `install` on every push. The other stands run on every push to `main` that touches the
library, the stands or the lockfile, every Monday (broker images, client releases and runner images
change without a commit here) and before a release.

Planned as the stands grow: a local registry once there is more than one package to install
together, and a run log in `runs/` with the installed versions.
