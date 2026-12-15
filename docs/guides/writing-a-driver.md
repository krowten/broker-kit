---
description: What a broker-kit driver must do, the delivery rules it has to keep, and how to prove it with the conformance suite.
---

# Writing a driver

A driver connects broker-kit to one backend. It moves bytes and headers and keeps delivery state for
each consumer group. Everything above that (CloudEvents envelopes, schema validation, retry
decisions, backoff, attempt limits, tracing) belongs to the core, so a driver stays small.

`Driver`, `Delivery` and `Capabilities` are typed in the [API reference](../api/broker-kit.md#driver-1), the suite in [broker-kit/conformance](../api/broker-kit/conformance.md).

The contract is the `Driver` type and the types it uses, exported from `broker-kit`. A third-party
driver depends on them with `import type` only, plus the helpers `assertName`, `deadLetterTopic`
and `DEAD_LETTER_GROUP`. This page and the JSDoc of those types in the API reference describe
every rule; the conformance suite checks them. The in-memory driver (`broker-kit/memory`) passes
the whole suite and is a working model when you need to see one.

## The shape of a driver

```ts
import type { Driver } from 'broker-kit';

export function myDriver(client: MyClient): Driver {
	return {
		name: 'mybroker',
		capabilities: {
			maxDelayMs: Infinity,
			lease: { kind: 'timer', maxMs: 12 * 60 * 60 * 1000, extend: true },
			dedup: null,
			confirm: 'durable',
			maxMessageBytes: 1024 * 1024
		},
		async ensure(topology) {},
		async publish(messages) {},
		async *consume(subscription, signal) {},
		async close() {}
	};
}
```

- `ensure` creates topics, groups, and a dead-letter topic for every group except `DEAD_LETTER_GROUP`:
  `deadLetterTopic(topic, group)`, read by the group `DEAD_LETTER_GROUP`. It is idempotent and safe
  when two processes call it at the same time.
- `publish` resolves once the backend confirmed every message. A message reaches every group of its
  topic that existed when it was published, and no other group. A message on a topic without groups
  is dropped. A message with `group` set goes to that group only (the core uses it to requeue a
  dead letter to the group that failed it); when that group does not exist, it is dropped too.
  The core never sets `group` together with `notBefore`. A publish to a topic that was never
  ensured may throw, and should when the backend can tell (NATS, RabbitMQ and Redis do): after a
  failed send the core runs `ensure` again before the next one.
- `consume` yields deliveries for one group until the signal aborts or the driver closes.
- `stats` is optional: `waiting`, `inFlight` and `delayed` counters for one group. Leave out a
  counter the backend cannot provide.
- `describe` is optional: the broker's names and bindings for one topic (and group), as a
  `ChannelDescription`. If your driver carries headers under other names than the library's,
  return `headerName` too, so the document's header schema shows the names on the wire. `generateAsyncApi` calls it; without it, generating a document for your
  driver fails with `The … driver does not describe its broker names (it has no describe)`.
- `close` stops the driver and closes what it opened itself. Clients the user passed in stay open.
  A settle (`ack`, `retry`, `deadLetter`, `release`, `extend`) called after `close` resolves and
  changes nothing.

Topic and group names follow `assertName`: lowercase letters, digits, `.`, `_`, `-` (no `.` in a
group name), at most 100 characters for a group and 205 for a topic, so that a dead-letter topic of
the longest names fits; topics that contracts declare stay at 100. A driver may rely on that when it maps names to backend
identifiers, and on a dead-letter topic name `<topic>.<group>.dlq` splitting back into its topic
and group.

## Delivery rules

A delivery is one message handed to one group. Its identity is the pair of message id and group.

1. **Bytes in, bytes out.** `headers` and `body` come back exactly as published: unicode header
   values, empty header values, an empty body and arbitrary binary bodies included. `id` is the id
   given to `publish`.
2. **Fan-out by group.** Each group declared before publishing gets the message once; a group
   declared later does not get it.
3. **One holder per lease.** Within a group, a message is handed to one consumer at a time.
4. **`maxInFlight`.** A consumer never holds more unsettled deliveries than `maxInFlight`. A
   delivery keeps its slot until it is settled, even when its lease expired and the message went
   to another consumer meanwhile.
5. **`attempt`** is 1 for the first delivery of a message to a group and grows by one with every
   later delivery to that group, whatever the reason: `retry`, `release`, an expired lease, a crashed
   consumer. It never resets after a delayed retry. A dead-lettered message starts at 1 again.
6. **One settle per delivery.** Exactly one of `ack`, `retry`, `deadLetter` or `release` takes
   effect. A second call is a no-op: it does not throw and does not change anything.
7. **`retry(delayMs)`** delivers the message again to the same group only, not before `delayMs`. A
   pending retry does not count towards `maxInFlight`, survives a consumer restart, and is not
   redelivered by the lease while it waits, even when the delay is longer than the lease.
8. **`deadLetter(headers)`** moves the message to `subscription.deadLetterTopic` with the original
   body, the original headers plus the given ones, and removes it from the group.
9. **`release()`** gives the message back to the group right away.
10. **`notBefore`** holds a message back in every group. Messages delayed far into the future never
    take a `maxInFlight` slot from messages that are ready now.
11. **Leases.** With `lease.kind: 'timer'`, a delivery left unsettled for `leaseMs` goes to another
    consumer of the group, and `extend()` restarts the lease. With `lease.kind: 'connection'`, it
    comes back when the consumer's connection or channel goes away. Where one lease covers the whole
    group, a subscription with `keepGroupLease` (the core sets it for `requeue`) reads with the lease
    the group already has instead of setting its own.
12. **Late settles are harmless.** Settling after the lease expired does not throw and does not
    touch the copy that was redelivered meanwhile: a late `ack` does not remove it, a late `retry`
    does not duplicate it, a late `deadLetter` does not put it in the dead-letter topic.
13. **Abort releases, close does not.** When the `consume` signal aborts, the iteration finishes
    and every unsettled delivery of that consumer goes back to the group at once, like `release`.
    `close` only stops: unsettled deliveries come back the way they would after a crash.
14. **Deduplication.** When `dedup` is not null, a second message with the same `dedupKey` on the
    same topic within the window produces no delivery.
15. **Headers are opaque.** A driver stores and returns every header as it is, `bk-` headers
    included: the core writes those (`HEADER_PREFIX`, the names in `LIBRARY_HEADERS`) on dead
    letters and requeued messages and reads them back. A driver may rename headers on the wire, as
    the NATS and RabbitMQ drivers do to follow the CloudEvents bindings, as long as `consume` gives
    them back under their original names.

## Capabilities

`capabilities` is how a driver tells the core what the backend can do. The core checks the
application's requirements against it at startup, and the conformance suite skips the scenarios a
driver does not claim to support. Declare them honestly: a capability you claim is a capability the
suite tests.

| Field             | Meaning                                                                                                                                                    |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `maxDelayMs`      | Longest `notBefore` or `retry` delay honoured. `Infinity` when unbounded.                                                                                  |
| `lease.kind`      | `timer`: unsettled deliveries come back after `leaseMs`. `connection`: when the connection closes; `leaseMs` is ignored.                                   |
| `lease.maxMs`     | Longest `leaseMs` the backend accepts.                                                                                                                     |
| `lease.extend`    | Whether deliveries have `extend()`. `extend` must be present exactly when this is true.                                                                    |
| `dedup`           | `{ windowMs }`, or `null` when the driver does not deduplicate.                                                                                            |
| `confirm`         | `durable`: `publish` resolves after the message is persisted. `accepted`: after the backend accepted it.                                                   |
| `maxMessageBytes` | Largest message the backend accepts, counting the body and every header name and value as UTF-8. Leave headroom for whatever the backend adds on the wire. |

What the suite skips:

- lease expiry, `extend` and late-settle scenarios when `lease.kind` is `connection`;
- the `extend` scenario when `lease.extend` is false;
- delay scenarios (`retry` with a delay, `notBefore`) when `maxDelayMs` is below
  `max(1.5 × leaseMs + 0.25, 2 × timeoutMs)`;
- the deduplication scenario when `dedup` is null;
- the stats scenario when the driver has no `stats` method.

The suite does not check `describe`: test the names it returns against your broker yourself, for
example by generating an AsyncAPI document and reading the addresses back from a client.

## Running the conformance suite

`broker-kit/conformance` exports `conformanceScenarios`. It creates one driver to read its
capabilities, closes it, and returns a list of scenarios. Each scenario is
`{ name, run, skip? }`: `run` throws an `Error` on failure, and `skip` holds the reason when the
scenario does not apply. The module depends on no test framework.

```ts
type ConformanceOptions = {
	/** Creates a new driver instance with its own connections. Called several times per scenario. */
	createDriver: () => Promise<Driver> | Driver;
	/** Lease used by scenarios, ms. Default 1000. */
	leaseMs?: number;
	/** Upper bound for "the message must arrive" waits, ms. Default 5000. */
	timeoutMs?: number;
};
```

`createDriver` must return a new instance every time, and every instance must reach the same
broker state: the suite uses several instances to stand for competing consumers, a crashed process
and a process started later. For a networked backend that is a new client to the same server; for
an in-process one, a server object they all share (`memory({ server })` with one
`createMemoryServer()`, for example). Instances that do not share state fail the scenarios about
crashed and later consumers. Every
scenario uses fresh random topic and group names and closes everything it opened, even when it
fails, so the suite can run against a shared live broker, alongside other test files.

### node:test

<!-- snippet: integration/stands/usage/app/writing-a-driver/conformance.test.ts#conformance-node-test -->

```ts
import { test } from 'node:test';

import { conformanceScenarios } from 'broker-kit/conformance';
import { createMemoryServer, memory } from 'broker-kit/memory';

// The in-memory driver stands in for yours. Every driver the suite creates must reach the same
// broker: these share one in-process server. Instances of an in-process driver of your own share
// whatever object holds its state; a networked driver opens a new client to the same server.
const server = createMemoryServer();

for (const s of await conformanceScenarios({ createDriver: () => memory({ server }) })) {
	test(s.name, { skip: s.skip ?? false, timeout: 30_000 }, s.run);
}
```

Run the file with `node --test conformance.test.ts` (Node 22.18 or newer runs `.ts` files as they
are; older versions need `--experimental-strip-types`).

### Against a real broker

The same with a networked backend. The Redis driver stands in for yours here; the part that
matters is that every driver gets a client of its own and that the clients are closed when the run
ends. `driver.close()` leaves the clients it was given open, so without the `after` hook their
sockets keep the test process running after the last scenario.

The scenarios close their drivers but do not delete what they created on the broker: every one
leaves its streams, queues or rows under fresh random names. Give the suite a prefix (or schema,
or vhost) of its own, as `prefix: 'conformance'` here, and delete it after the run, or run it
against a throwaway broker.

| Backend    | Deleting what a run under one prefix left                                                                                                    |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| Redis      | `redis-cli --scan --pattern '<prefix>:*' \| xargs redis-cli unlink` (on a cluster, on every primary)                                         |
| NATS       | delete every stream whose name starts with `<prefix>_` (`nats stream ls`, `nats stream rm`)                                                  |
| PostgreSQL | `DROP SCHEMA <schema> CASCADE`                                                                                                               |
| RabbitMQ   | delete the exchanges and queues starting with `<prefix>.` (management UI or `rabbitmqadmin`), or use a vhost of its own and delete the vhost |

<!-- snippet: integration/stands/usage/app/writing-a-driver/conformance-redis.test.ts#conformance-real-broker -->

```ts
import { after, test } from 'node:test';

import { conformanceScenarios } from 'broker-kit/conformance';
import { redis } from 'broker-kit/redis';
import { createClient } from 'redis';

// A new client for every driver: the suite uses several to stand for separate processes.
// driver.close() leaves a client it was given open, so the run closes them at the end;
// without that, the open sockets keep the process alive after the last test.
const clients: Array<{ close(): Promise<unknown> }> = [];
async function createDriver() {
	const client = createClient({ url: 'redis://localhost:6379' });
	client.on('error', () => {});
	clients.push(client);
	await client.connect();
	return redis({ client, prefix: 'conformance' });
}
after(() => Promise.all(clients.map((client) => client.close())));

for (const s of await conformanceScenarios({ createDriver })) {
	test(s.name, { skip: s.skip ?? false, timeout: 30_000 }, s.run);
}
```

### bun:test and Vitest

Only the loop changes; `createDriver` and the hook that closes the clients stay as above
(`afterAll` instead of `after`):

```ts
// bun:test
import { afterAll, test } from 'bun:test';

for (const s of await conformanceScenarios({ createDriver })) {
	(s.skip ? test.skip : test)(s.name, s.run, 30_000);
}
```

```ts
// Vitest
import { afterAll, test } from 'vitest';

for (const s of await conformanceScenarios({ createDriver })) {
	test.skipIf(s.skip !== undefined)(s.name, s.run, 30_000);
}
```

### Timing

With the defaults the whole suite takes about 20 seconds plus the broker's own latency. Waits scale
with the options:

- "must arrive" waits are `timeoutMs` (plus the delay or lease being tested);
- "nothing else arrives" checks watch for `leaseMs / 2`;
- lease scenarios use `leaseMs`; every other scenario uses a lease of
  `min(lease.maxMs, 6 × max(leaseMs, timeoutMs))`, so it never expires by accident;
- retry delays are `1.5 × leaseMs + 0.25` ms: longer than the lease on purpose, and not a whole
  number, as jittered backoff gives, so a driver must not lose the delay to rounding;
- a scheduled delivery may arrive up to 50 ms early before the suite calls it too early.

Raise `leaseMs` when your backend checks leases in coarse steps (a reaper that runs once a second,
for example), and `timeoutMs` for a slow broker in CI.

### How a crash is simulated

The suite takes a delivery with driver A, then calls `A.close()` without settling the delivery and
without aborting the consumer's signal (an abort would release the delivery gracefully). A driver B
created afterwards in the same group must receive the message with `attempt: 2` within
`leaseMs + timeoutMs`. A timer-lease driver passes when the lease expires; a connection-lease driver
passes when closing the connection hands the message back. Either way, `close()` must not release
or acknowledge unsettled deliveries itself.
