---
description: Test handlers and producers with the in-memory driver, and simulate several processes sharing one broker.
---

# Testing

The in-memory driver (`broker-kit/memory`) implements the full driver contract: groups, leases,
delays, retries, dead letters, deduplication and stats. Tests run against it with the same bus,
contracts and handlers as production, without a broker.

The memory driver is typed in the [API reference](../api/broker-kit/memory.md).

The examples below test one job and its handler, each in a module of its own, as in an
application:

<!-- snippet: integration/stands/usage/app/testing/contracts.ts#testing-contracts -->

```ts
import { defineJob } from 'broker-kit';
import { z } from 'zod';

export const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), template: z.string() })
});
```

<!-- snippet: integration/stands/usage/app/testing/workers.ts#testing-workers -->

```ts
import type { HandlerContext, PayloadOutput } from 'broker-kit';

import type { sendEmail } from './contracts.ts';

// The handler under test. In an application it would send the email; here it records who got
// one in a list the test passes in, so the test can check it.
export async function handleSendEmail(
	payload: PayloadOutput<typeof sendEmail>,
	_ctx: HandlerContext,
	sent: string[]
) {
	sent.push(payload.to);
}
```

The test runs the handler on a bus with the in-memory driver:

<!-- snippet: integration/stands/usage/app/testing/send-email.test.ts#testing-first-test -->

```ts
import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';

import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { sendEmail } from './contracts.ts';
import { handleSendEmail } from './workers.ts';

let bus = createBus({ driver: memory() });
afterEach(async () => {
	await bus.close();
	bus = createBus({ driver: memory() });
});

test('a welcome email is sent', async () => {
	const sent: string[] = [];
	const worker = bus.work(sendEmail, (payload, ctx) => handleSendEmail(payload, ctx, sent));
	await worker.ready;

	await bus.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });

	await waitFor(() => sent.length === 1);
	assert.deepEqual(sent, ['ada@example.com']);
});
```

The runner here is Node's `node:test`; the same test reads the same under `bun:test` or Vitest.
Handlers run asynchronously, so wait for the effect instead of sleeping a fixed time. A small
polling helper is enough:

<!-- snippet: integration/stands/usage/app/testing/send-email.test.ts#testing-wait-for -->

```ts
async function waitFor(check: () => boolean, ms = 2000) {
	const deadline = Date.now() + ms;
	while (!check()) {
		if (Date.now() > deadline) throw new Error('timed out');
		await new Promise((resolve) => setTimeout(resolve, 5));
	}
}
```

## Retries without waiting

Pass a short backoff in tests so retries happen in milliseconds:

<!-- snippet: integration/stands/usage/app/testing/send-email.test.ts#testing-short-backoff -->

```ts
bus.work(sendEmail, handler, { backoff: () => 5, maxAttempts: 3 });
```

Read what ended up in the dead-letter topic with `bus.deadLetters(contract).consume(...)`, and
queue counters with `bus.stats(contract)`.

## Several processes

Driver instances that share a `MemoryServer` behave like separate processes connected to one
broker. Use it for producer/consumer tests, competing workers, or a worker that restarts:

<!-- snippet: integration/stands/usage/app/testing/memory-server.test.ts#memory-server -->

```ts
import { createMemoryServer, memory } from 'broker-kit/memory';

const server = createMemoryServer();
const api = createBus({ driver: memory({ server }), source: 'api' });
const worker = createBus({ driver: memory({ server }), source: 'worker' });
```

## Simulating backend limits

Real brokers have limits the memory driver does not: a maximum delay, a maximum lease, no
deduplication. Wrap the driver with tighter capabilities to check that your options fit the
backend you deploy on:

<!-- snippet: integration/stands/usage/app/testing/limits.test.ts#testing-limits -->

```ts
const base = memory();
const likeProduction = { ...base, capabilities: { ...base.capabilities, dedup: null } };
const bus = createBus({ driver: likeProduction });

// Throws: the driver does not deduplicate.
await bus.enqueue(sendEmail, payload, { dedupKey: 'x' });
```

The wrapper shares its state with `base`: closing one closes the other. Create a new `memory()` for
each wrapper rather than reusing one driver across tests.

## Messages from other services

To test a handler against what a service in another language sends, publish raw bytes through
the driver with the headers from [Message format](../reference/message-format.md):

<!-- snippet: integration/stands/usage/app/testing/raw-message.test.ts#testing-raw-message -->

```ts
const driver = memory();
const bus = createBus({ driver });
await bus.work(sendEmail, handler).ready;

await driver.publish([
	{
		id: 'py-1',
		topic: 'email.send',
		headers: {
			'ce-specversion': '1.0',
			'ce-id': 'py-1',
			'ce-source': 'billing',
			'ce-type': 'email.send',
			'content-type': 'application/json'
		},
		body: new TextEncoder().encode(JSON.stringify({ to: 'ada@example.com', template: 'invoice' }))
	}
]);
```
