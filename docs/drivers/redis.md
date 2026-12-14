---
description: The broker-kit driver for Redis Streams 8.4+ — setup with node-redis, key layout, how leases, retries, delays and dead letters are emulated, and what can go wrong.
---

# Redis Streams

`broker-kit/redis` runs broker-kit on Redis Streams. Redis has consumer groups, but no lease timer,
no redelivery, no delayed delivery, no per-group retry and no dead-letter queue. The driver builds
all of them from streams, sorted sets and Lua scripts, and the consume loops do the moving.

## Setup

The driver takes a connected [node-redis](https://github.com/redis/node-redis) v6 client. It opens
one extra connection per running consumer with `client.duplicate()` (blocking reads would stall
everything else on a shared connection) and closes only those. Your client stays open.

<!-- snippet: integration/stands/usage/app/drivers/redis.ts#redis-setup -->

```ts
import { createClient } from 'redis';
import { redis } from 'broker-kit/redis';

const client = createClient({ url: 'redis://localhost:6379' });
client.on('error', (error) => console.error(error));
await client.connect();

const driver = redis({ client });
```

Install `redis` yourself (`npm install redis`); it is an optional peer dependency of broker-kit.

On a Redis Cluster, pass a connected cluster client from `createCluster` as `client` instead; the
driver tells the two apart by the cluster client's `getNodeClientForKey`. A running consumer then
opens one connection to the primary that serves its topic: `duplicate()` of that node's client. See
[Redis Cluster](#redis-cluster) for what changes.

### Options

Every export of `broker-kit/redis` with its types is in the [API reference](../api/broker-kit/redis.md#redisoptions).

| Option           | Default   | Meaning                                                                                                                               |
| ---------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `client`         | required  | A connected node-redis client: `createClient` for a standalone Redis, `createCluster` for a Redis Cluster.                            |
| `prefix`         | `'bk'`    | Prefix of every key, up to 32 letters, digits, `.`, `_`, `:` and `-`, starting with a letter or digit. Give each application its own. |
| `pollIntervalMs` | `1000`    | Longest a consumer blocks before it checks for expired leases and due retries again. Expired leases are noticed up to this much late. |
| `dedupWindowMs`  | `100_000` | How long a `dedupKey` is remembered.                                                                                                  |
| `entryFormat`    | none      | Another layout for entries of topic streams, to share a topic with a program that has its own. See [Entry format](#entry-format).     |

## Required Redis version

Redis **8.4 or newer**. The driver uses:

| Command                           | Since | Used for                                                                                       |
| --------------------------------- | ----- | ---------------------------------------------------------------------------------------------- |
| `XREADGROUP ... CLAIM <min-idle>` | 8.4   | One read returns released entries, entries whose lease expired, and new entries, in that order |
| `XACKDEL ... ACKED`               | 8.2   | Acknowledge, and delete the entry once every group of the stream has acknowledged it           |
| `XCLAIM ... JUSTID`               | 5.0   | `extend()`: resets the idle time without counting a delivery                                   |
| `XCLAIM ... TIME 0 RETRYCOUNT`    | 5.0   | `release()`, and returning entries a read fetched but the consumer had no room for             |
| `XPENDING`, `XINFO GROUPS`        | 5.0   | Ownership checks and `stats`                                                                   |
| `EVALSHA` with `cmsgpack`         | —     | Every multi-step change is one Lua script                                                      |
| `CLIENT ID`, `CLIENT UNBLOCK`     | 5.0   | Waking a consumer's own blocked read after `release`, `retry` or an abort                      |

The driver does not use `XNACK` (8.8), which Redis Software and Redis Cloud do not support; see
[`release()`](#how-delivery-works) for what it does instead.

### Managed services

As of November 2026, from the providers' documentation. Only self-hosted Redis is tested.

| Service                                                      | Works                                 | Why                                                                                                              |
| ------------------------------------------------------------ | ------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| Redis Open Source 8.4+, self-hosted                          | Yes                                   | Tested on 8.4 and the latest 8.x; Cluster on the latest                                                          |
| Redis Cloud, Redis Software, Azure Managed Redis             | With a database on Redis 8.4 or newer | Their compatibility tables list `XACKDEL` and `XREADGROUP` as supported; not tested                              |
| Upstash                                                      | Unknown                               | Its compatibility page claims the protocol up to 8.4; `XREADGROUP ... CLAIM` and `cmsgpack` in Lua are unchecked |
| AWS ElastiCache and MemoryDB, Google Memorystore             | No                                    | They run Valkey or Redis OSS 7.x                                                                                 |
| DigitalOcean, Aiven, Heroku, Render and other Valkey hosting | No                                    | They run Valkey or Redis 7.x                                                                                     |
| Valkey (any version)                                         | No                                    | It has neither `XACKDEL` nor `XREADGROUP ... CLAIM`                                                              |

## Key layout

Every key of a topic carries the topic as a hash tag, so a topic's keys live in one Cluster slot:

| Key                                    | Type       | Holds                                                                        |
| -------------------------------------- | ---------- | ---------------------------------------------------------------------------- |
| `<prefix>:{<topic>}:stream`            | stream     | Published messages; one consumer group per broker-kit group                  |
| `<prefix>:{<topic>}:g:<group>:stream`  | stream     | The group's private stream: retries and delayed messages that came due       |
| `<prefix>:{<topic>}:g:<group>:delayed` | sorted set | The group's pending retries and `notBefore` messages, scored by due time     |
| `<prefix>:{<topic>}:delayed:<uuid>`    | hash       | A `notBefore` message waiting for several groups, stored once                |
| `<prefix>:{<topic>}:g:<group>:shared`  | sorted set | Keys of the messages stored once that wait for the group, scored by due time |
| `<prefix>:{<topic>}:g:<group>:lease`   | string     | `leaseMs` of the group's last consumer, read by `requeue`                    |
| `<prefix>:{<topic>}:dedup:<key>`       | string     | A `dedupKey` marker, expires after `dedupWindowMs`                           |

An entry has the fields `id` (message id), `headers` (headers as JSON), `body` (body bytes) and, in a
private stream, `attempt` (deliveries before this copy, like the PostgreSQL column of that name). A
dead-letter topic `<topic>.<group>.dlq` is an ordinary topic with the group `dlq`. Entries of topic
streams can have another layout, see [Entry format](#entry-format).

A message with `group` set is added by the publish script straight to that group's private stream,
after the dedup check. If the group does not exist, nothing is written.

An [AsyncAPI document](../guides/asyncapi.md#broker-addresses-and-bindings) generated with this
driver gives each channel the key of its topic stream (on a cluster, a dead-letter topic's key with
its source topic's hash tag) and each `receive` operation its group and streams.

## Entry format

Redis has no CloudEvents binding, so a program that reads or writes a topic's stream has to know
the layout of its entries. When that program has a layout of its own, such as a Python service on
FastStream or a Go service on Watermill, give the driver an `entryFormat`: two functions that turn a
message into the fields of an entry and back. The [FastStream](../recipes/faststream.md) and
[Watermill](../recipes/watermill.md) recipes have one for each; the example below writes CloudEvents
in structured mode.

<!-- snippet: integration/stands/usage/app/drivers/structured.ts#redis-entry-format -->

```ts
import type { Headers } from 'broker-kit';
import type { RedisEntryFormat } from 'broker-kit/redis';

/** CloudEvents in structured mode: the whole event as JSON in the entry's one field `event`. */
export const structured: RedisEntryFormat = {
	encode(_topic, { headers, body }) {
		const event: Record<string, string> = {};
		for (const [name, value] of Object.entries(headers)) {
			if (name.startsWith('ce-')) event[name.slice(3)] = value;
			else if (name === 'content-type') event.datacontenttype = value;
			else event[name] = value; // traceparent: the CloudEvents tracing extension
		}
		event.data_base64 = Buffer.from(body).toString('base64');
		return { event: JSON.stringify(event) };
	},
	decode(_topic, fields) {
		const raw = fields.get('event');
		if (!raw) return undefined; // not this layout: read it as broker-kit's own
		const { data_base64, datacontenttype, ...attributes } = JSON.parse(Buffer.from(raw).toString());
		const headers: Headers = {};
		for (const [name, value] of Object.entries(attributes)) {
			headers[name === 'traceparent' ? name : `ce-${name}`] = String(value);
		}
		if (datacontenttype) headers['content-type'] = datacontenttype;
		return { id: headers['ce-id'] ?? '', headers, body: Buffer.from(data_base64 ?? '', 'base64') };
	}
};
```

<!-- snippet: integration/stands/usage/app/drivers/redis.ts#redis-entry-format-use -->

```ts
const driver = redis({ client, entryFormat: structured });
```

How it applies:

- **Only to topic streams.** `encode` lays out the entries that `publish` adds to a topic's stream;
  `decode` reads the entries consumers take from it. A group's private stream, delayed messages,
  retries and dead-letter topics keep broker-kit's layout: only broker-kit reads them. A message sent
  to one group (`group` set) goes to that group's private stream and is not encoded.
- **Both functions get the topic's name**, so one driver can use a different layout per topic, and
  broker-kit's own for the rest.
- **`decode` returns `undefined`** for an entry that is not in its layout; the driver then reads it as
  broker-kit's own, so a topic can carry both while services move over. A `decode` that throws,
  or returns no string `id` or no `Uint8Array` body, counts as `undefined`; header values that are
  not strings are dropped. An entry that neither layout reads, or one whose headers lack the
  CloudEvents attributes, reaches the consumer without them and is dead-lettered as
  `invalid-message` (see [Errors](../reference/errors.md)).
- **`encode` must return at least one field**; `publish` throws a `TypeError` otherwise. Field values
  are strings or bytes.
- **Every broker-kit service that writes to a topic needs the same format for it.** A service
  without it writes broker-kit's layout, which the other program may not read.
- **The headers carry the CloudEvents attributes** (`ce-id`, `ce-type`, `ce-source`,
  `ce-specversion`, `content-type`, `traceparent`); `encode` decides where they go, and `decode` must
  give them back, or the message is dead-lettered.
- `maxMessageBytes` counts the body and the headers as JSON, not the encoded entry.

## How delivery works

**Fan-out.** `ensure` creates each group on the topic stream at `$`, so a group created later does
not see older messages, and a private stream for the group. `publish` runs one script per message
that reads the topic's groups and writes in the same step; a topic without groups drops the message.
A consumer reads both its group's streams with one blocking `XREADGROUP`.

**Leases.** Every read passes `CLAIM <leaseMs>`: entries that stayed unsettled for `leaseMs` are
taken over by whichever consumer reads next, and their delivery counter grows. A crashed process
leaves its entries in the group's pending list until some consumer of the group reads again; with
no consumer running nothing comes back; a consumer started later picks them up on its first read once their lease has run out.
`extend()` re-claims the entry to the same consumer with `JUSTID`, which resets the idle time
without counting a delivery.

The lease that counts is the reader's, not the one the message was delivered with: a consumer with a
shorter `leaseMs` takes messages from one with a longer `leaseMs`. Subscriptions of one group should
use the same value. `requeue` reads with the lease of the dead-letter group's last consumer.

**Ownership.** Each delivery remembers its consumer name and the entry's delivery counter. Every
settle call runs a script that checks both against `XPENDING` before it changes anything. Once the
entry was reclaimed (by another consumer or by this one after its lease ran out) or released, the
counter or the owner differs and the late call does nothing.

**`attempt`** is the entry's `attempt` field (0 on the topic stream) plus its delivery counter in the
group. Measured on Redis 8.4.8 and 8.10.3: a first read sets the counter to 1, every `CLAIM` takes
it one up, `XCLAIM ... JUSTID` leaves it alone and `XCLAIM ... RETRYCOUNT <n>` sets it. `release()`
keeps it (so the next read makes it +1); handing back an entry the consumer had no room for takes it
one down (an undone read). A retry moves the
message into another stream where the counter starts again, so the driver carries the earlier
deliveries in `attempt`.

**`retry(delayMs)`** atomically acknowledges the entry for this group (other groups keep their
copy) and adds it to the group's delayed set with its due time from the Redis clock. A pending retry
is not in any pending list, so it takes no `maxInFlight` slot, survives restarts, and no lease can
fire while it waits — the Kombu failure, where a retry longer than the visibility timeout runs the
task again and again, cannot happen. `retry(0)` is a `release()`.

**Delays.** A `notBefore` message goes into the delayed set of every broker-kit group that exists
when it is published; groups of other programs on the topic stream get nothing (see the recipes for
[FastStream](../recipes/faststream.md) and [Watermill](../recipes/watermill.md)). For one group the
set holds the message itself. For several, the message is stored once in a hash, each group's
`shared` set holds the hash's key, and the last group to move the message deletes it. Whether a message is delayed is decided
by the sender's clock, like every driver's delays: one already due by the Redis clock is moved by
the next consumer loop, within `pollIntervalMs`. Consumer loops move due members into the group's private stream with a script
(`ZRANGE ... BYSCORE`, `XADD`, `ZREM` in one step, so nothing is lost or doubled between them) and
block no longer than until the next due time. When no consumer of a group runs, nothing moves, and
nothing has to.

**`release()`** re-claims the entry to a placeholder consumer named `released` with
`XCLAIM ... TIME 0 JUSTID`: its last delivery is then at time 0, so it has been idle longer than any
lease and the next read of any consumer takes it first (`CLAIM` takes the longest idle entries
first). This is what `XNACK` (8.8) does, without needing it. `IDLE` would not work: Redis turns an
idle time longer than its clock into 0. The `released` consumer stays in the group's consumer list
(`XINFO CONSUMERS`); every other consumer is deleted when its consume loop ends, and `stats` counts
the entries of `released` as waiting.

**`deadLetter(headers)`** adds the original body with the merged headers to the dead-letter topic
and `XACKDEL`s the original for this group, in one script.

**Retention.** Every acknowledgement is `XACKDEL ... ACKED`: the entry is deleted once every group
of the stream has read and acknowledged it, and kept while any group still needs it. A group that
never consumes keeps every message of its topic in memory.

**Deduplication** is a `SET NX PX` marker written in the publish script, so duplicates are dropped
inside one batch and for delayed messages too. Native `XADD IDMP` (8.6) does not fit: its window is
at most 86 400 s, it remembers at most 10 000 ids per producer, and it cannot cover messages that
wait in a sorted set.

**Stats.** `waiting` is the group's lag on both streams plus released entries; `inFlight` is what
consumers own in the pending lists (an entry whose lease expired counts as in flight until someone
reclaims it); `delayed` is the size of the delayed and shared sets.

## Failure modes

- **Late redelivery.** An expired lease is noticed on a consumer's next read, up to
  `pollIntervalMs` later; a release or retry from another process too.
- **Clock skew.** `notBefore` is an absolute time from the publisher's clock compared with the
  Redis clock; retry delays use the Redis clock only.
- **Dead consumers.** A consumer that stops gracefully removes itself from the group. One that
  crashed stays listed in `XINFO CONSUMERS` with nothing pending once its entries were reclaimed.
- **Disconnects.** A consumer whose connection fails ends its iteration with the error; deliveries
  it held come back after their lease.
- **Large backlogs of delayed messages** cost memory: a delayed message is stored once, plus a
  sorted-set member per group. Retries are stored per group, since each group retries on its own.

## Persistence and replication

`publish` resolves when Redis has executed the write, so the driver declares
`confirm: 'accepted'`. Whether the message survives a crash depends on your persistence settings:
with RDB snapshots only, the last minutes are lost; use AOF (`appendonly yes`, `appendfsync
everysec` loses at most about a second, `always` nothing but costs throughput). Replication is
asynchronous: a failover can lose acknowledged writes and roll back delivery counters. `WAIT
<replicas> <timeout>` after publishing narrows that window but does not close it; the driver does
not call it.

A failover that moves the endpoint, as managed services do, needs nothing from the application: the
client loses its connections, reconnects to the same address and finds the promoted replica. In the
integration stand the primary was killed under traffic, the replica promoted and the endpoint
pointed at it; work resumed within seconds. Only what the replica had not received yet can be lost
that way; in that run it had everything.

Set `maxmemory-policy noeviction` on a Redis that holds queues. Under the other policies a Redis
that runs out of memory deletes keys to make room, streams and delayed sets included, and the
messages in them are gone without an error; with `noeviction` writes fail instead, and `publish`
rejects.

## Dead connections

node-redis sends no pings and has no socket timeout by default. A blocking `XREADGROUP` on a
connection that went silent (a NAT gateway or load balancer that dropped its state, a pulled cable)
waits forever, without an error: TCP keepalive, which node-redis turns on, does not probe a socket
with unacknowledged data. Set a socket timeout, pings to keep an idle client under it, and a
reconnect strategy:

<!-- snippet: integration/stands/usage/app/drivers/redis.ts#redis-timeouts -->

```ts
const client = createClient({
	url: 'redis://localhost:6379',
	pingInterval: 5_000,
	socket: {
		socketTimeout: 15_000,
		// The default strategy gives up for good after a socket timeout.
		reconnectStrategy: (retries) => Math.min(2 ** retries * 50, 2_000)
	}
});
```

- `socketTimeout` closes a connection that received nothing for that long. Keep it well above
  `pollIntervalMs` (the longest a consumer's blocking read waits) and above `pingInterval`.
- The `reconnectStrategy` is required: node-redis's default does not reconnect after a socket
  timeout, and the client then stays closed.
- The connections the driver opens with `duplicate()` inherit these options.
- On a Redis Cluster, put the same settings in `defaults` of `createCluster`: see
  [Redis Cluster](#redis-cluster).
- A send while the connection is silent or reconnecting does not fail: node-redis keeps the
  command in its offline queue and sends it once the connection is back, so `enqueue` and
  `publish` can wait as long as the outage. Pass `disableOfflineQueue: true` to `createClient` to
  make them fail at once instead, or put a timeout of your own around a send that must not wait.

In the integration stand, with the open connections black-holed after a 90 s outage, work resumed
within a few seconds of the network coming back (the `reconnectStrategy` above waits up to 2 s
between attempts); with the defaults the worker never resumed.

## Redis Cluster

Pass a connected client from `createCluster`. The timeouts of [Dead connections](#dead-connections)
go in `defaults`, which node-redis applies to the connection of every node; the driver's own read
connections are `duplicate()`s of those and take them too:

<!-- snippet: integration/stands/usage/app/drivers/redis-cluster.ts#redis-cluster -->

```ts
import { createCluster } from 'redis';
import { redis } from 'broker-kit/redis';

const cluster = createCluster({
	rootNodes: [{ url: 'redis://localhost:7001' }],
	// Every node connection takes these, the ones the driver opens with duplicate() included.
	defaults: {
		pingInterval: 5_000,
		socket: {
			socketTimeout: 15_000,
			reconnectStrategy: (retries) => Math.min(2 ** retries * 50, 2_000)
		}
	}
});
cluster.on('error', (error) => console.error(error));
await cluster.connect();

const driver = redis({ client: cluster });
```

With these settings, in the integration stand a cluster frozen for 40 s under traffic (every node,
with the connections open) lost nothing: the worker's read failed with the socket timeout, was
reported to `onError` and reconnected once the cluster answered, and work resumed within a second.
A `bus.close()` during a freeze returned after `shutdownTimeoutMs` plus 5 s.

One seed node in `rootNodes` is enough: the client discovers the others. List more than one in
production, so that the client can start while one of them is down.

Every key of a topic carries the topic as its hash tag, so **one topic lives on one shard**: all of
its streams, delayed sets and dedup markers, for every group. Topics spread over the shards, a single
topic does not; a hot topic is as fast as the primary that holds it. Every script touches keys of
one slot only, so each step stays atomic, as on a standalone Redis.

**Dead letters stay with their source.** `deadLetter` moves a message from a topic to its
dead-letter topic `<topic>.<group>.dlq` in one script, so on a cluster the dead-letter topic's keys
use the source topic's hash tag: `<prefix>:{<topic>}:<topic>.<group>.dlq:stream` and so on. The
driver finds the source from the name: group names have no dots, so `<topic>.<group>.dlq` splits
back into one topic and one group. Nothing is stored for it, and the order in which topics are
ensured does not matter. A topic of your own named like a dead-letter topic (`orders.audit.dlq`)
is only placed on the shard of `orders`.

A standalone Redis keeps the plain layout from [Key layout](#key-layout) for dead-letter topics
too: keys written by a standalone deployment are not where a cluster deployment looks for them.

**Limits on a cluster:**

- **Resharding.** The publish script writes the delayed sets of the groups it finds and the hash of
  a delayed message, keys it cannot declare in advance; the script still runs because they share the declared key's slot.
  While that slot is being migrated, such a write can land on the old node. Move slots while no
  delayed messages are published, or accept that some may be lost.
- **Failover and moved slots.** A consumer reads from a connection to one primary. When its
  topic's slot moves or the primary fails over, the read fails, the iteration ends with the error,
  and the core starts the consumer again against the new primary. Deliveries it held come back
  after their lease. Replication is asynchronous here too (see above).
- Replicas are never read from: every command goes to the primary of the slot.

## Capabilities

| Capability        | Value                                              | Why                                                                                                                                                   |
| ----------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `maxDelayMs`      | `Infinity`                                         | Due times are sorted-set scores                                                                                                                       |
| `lease`           | `{ kind: 'timer', maxMs: Infinity, extend: true }` | `CLAIM`'s min-idle is a 64-bit ms value; nothing in Redis expires a pending entry                                                                     |
| `dedup`           | `{ windowMs: dedupWindowMs }`                      | `SET NX PX` marker                                                                                                                                    |
| `confirm`         | `'accepted'`                                       | Persistence and replication are asynchronous                                                                                                          |
| `maxMessageBytes` | 16 MiB (body plus headers JSON)                    | Redis takes up to 512 MB per value, but a large entry blocks the server while it is copied, and every retry copy and replica buffer pays for it again |

## Limits

- Messages larger than 16 MiB (body plus headers) are rejected by `publish` with a `RangeError`.
- A batch is not atomic: each message is its own script, sent in order on one connection.
- Every running consumer holds one connection.
- On a Redis Cluster one topic, with its dead-letter topics, lives on one shard.
- To delete a message by hand, use `XDELEX <key> DELREF IDS 1 <id>` (Redis 8.2+), which also removes
  it from every consumer group's pending list. A plain `XDEL` of a message a consumer has taken
  leaves it pending forever: Redis does not hand a deleted entry out again, and `stats` keeps
  counting it as in flight.
