---
description: The in-memory driver for tests and local development, and how to share one server between several buses.
---

# Memory driver

The memory driver implements the whole driver contract in process: groups, leases, delays,
retries, dead letters, deduplication and stats. It is the reference implementation of the
contract, and the one to use in tests. Nothing is persisted: when the process exits, every message
is gone.

<!-- snippet: integration/stands/usage/app/drivers/memory.ts#memory-setup -->

```ts
import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

const bus = createBus({ driver: memory() });
```

It needs no client package and no server.

## Options

Every export of `broker-kit/memory` with its types is in the [API reference](../api/broker-kit/memory.md#memoryoptions).

| Option          | Default  | Meaning                                                   |
| --------------- | -------- | --------------------------------------------------------- |
| `server`        | private  | A `MemoryServer` to share with other drivers (see below). |
| `dedupWindowMs` | `60_000` | How long a `dedupKey` is remembered.                      |

## Several processes in one test

State lives in a `MemoryServer`. Without the option each driver gets its own. Drivers created
from one `createMemoryServer()` behave like separate processes connected to one broker: they share
topics, groups and queues, but closing one driver does not stop the others.

<!-- snippet: integration/stands/usage/app/testing/memory-server.test.ts#memory-server -->

```ts
import { createMemoryServer, memory } from 'broker-kit/memory';

const server = createMemoryServer();
const api = createBus({ driver: memory({ server }), source: 'api' });
const worker = createBus({ driver: memory({ server }), source: 'worker' });
```

Use it for producer and consumer tests, competing workers, or a worker that restarts. See
[Testing](../guides/testing.md).

## Capabilities

| Capability        | Value                              |
| ----------------- | ---------------------------------- |
| `maxDelayMs`      | `Infinity`                         |
| `lease`           | `timer`, no maximum, `extend` true |
| `dedup`           | `{ windowMs: dedupWindowMs }`      |
| `confirm`         | `durable`                          |
| `maxMessageBytes` | 64 MiB                             |
| `stats`           | `waiting`, `inFlight`, `delayed`   |

## When to use it

- Unit and integration tests of handlers and producers.
- Local development without a broker.
- Never in production: a restart loses every queued and delayed message, and separate processes
  cannot share it.

## Differences from real brokers

- It is more permissive than any backend: no practical limit on delays, leases or message size.
  Wrap the driver with tighter `capabilities` to check that your options fit the backend you
  deploy on (see [Testing](../guides/testing.md#simulating-backend-limits)).
- Timing is exact: an expired lease or a due delay is noticed at once, while real brokers notice up
  to a polling interval later.
- Finding the next ready message scans the group's entries, which is fine for tests and slow for
  large queues.
