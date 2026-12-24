---
description: Build an order service from an empty folder - an HTTP API that stores orders and their messages in one PostgreSQL transaction, a worker process that emails and invoices, tests, and a clean shutdown for deployment.
---

# Tutorial: an order service

This tutorial builds a small but complete service on PostgreSQL:

- an **HTTP API** (with [Hono](https://hono.dev)) that stores an order and, in the same
  transaction, the job that emails its confirmation and the `order.placed` event;
- a **worker process** that sends the emails and, as the `billing` group, writes an invoice per
  order;
- **tests** for both;
- a **shutdown** that loses nothing when the service is redeployed.

It takes about half an hour. Every file below runs in this project's integration stand, which
starts the API and the worker as separate processes, places orders over HTTP and checks the
emails and invoices.

## Set up the project

You need Node 24 (or 22.18 and newer, the first release that runs TypeScript files without a
flag; broker-kit itself needs 22.17) and a PostgreSQL 15+ database.

```sh
mkdir shop && cd shop
npm init -y
npm pkg set type=module
npm install broker-kit @opentelemetry/api pg zod hono @hono/node-server
npm install -D typescript @types/node @types/pg
```

Node runs the files as they are and only strips the types, so the compiler is there to check
them. `tsconfig.json` tells it what Node accepts: imports with the `.ts` extension, and only
syntax that can be erased.

<!-- snippet: integration/stands/usage/app/tsconfig.json#tutorial-tsconfig -->

```
{
	"compilerOptions": {
		"target": "ES2023",
		"module": "nodenext",
		"allowImportingTsExtensions": true,
		"erasableSyntaxOnly": true,
		"verbatimModuleSyntax": true,
		"strict": true,
		"noUncheckedIndexedAccess": true,
		"skipLibCheck": true,
		"noEmit": true,
		"types": ["node"]
	},
	"include": ["**/*.ts"],
	"exclude": ["node_modules"]
}
```

Check the whole project with `npx tsc` at any point; it writes no files.

Point the services at the database with `DATABASE_URL`, for example in a `.env` file that Node
reads with `--env-file`:

```sh
DATABASE_URL=postgres://shop:shop@localhost:5432/shop
```

Create the role and the database once, as an admin in `psql`:

```sql
CREATE ROLE shop LOGIN PASSWORD 'shop';
CREATE DATABASE shop OWNER shop;
```

Do not name the application's role `broker_kit`, after the driver's schema: PostgreSQL's default
`search_path` (`"$user", public`) would then create the application's own tables in that schema
once it exists.

## Describe the messages

`contracts.ts` holds what the API and the worker agree on: a job to email the confirmation, and an
event that other parts of the system can subscribe to.

<!-- snippet: integration/stands/usage/app/tutorial/contracts.ts#tutorial-contracts -->

```ts
import { defineEvent, defineJob } from 'broker-kit';
import { z } from 'zod';

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), email: z.email(), total: z.number().positive() }),
	description: 'A customer placed an order'
});

export const sendConfirmation = defineJob({
	name: 'order.confirmation',
	schema: z.object({ orderId: z.string(), email: z.email() }),
	description: 'Email the order confirmation'
});
```

A job goes to one group of workers; an event goes to every group subscribed to it. See
[Concepts](./concepts.md) for the difference.

## Connect

`bus.ts` creates the connection pool and the bus once per process. Both the API and the worker
import it:

<!-- snippet: integration/stands/usage/app/tutorial/bus.ts#tutorial-bus -->

```ts
import { createBus } from 'broker-kit';
import { postgres } from 'broker-kit/postgres';
import pg from 'pg';

const { DATABASE_URL = 'postgres://localhost:5432/shop', SERVICE = 'shop' } = process.env;

export const db = new pg.Pool({
	connectionString: DATABASE_URL,
	max: 10,
	// Notice a dead connection instead of waiting on it forever.
	keepAlive: true,
	keepAliveInitialDelayMillis: 10_000,
	query_timeout: 30_000,
	connectionTimeoutMillis: 10_000
});
// A connection that breaks is an event too, and without a listener it ends the process: on the pool
// while the connection is idle, on the client inside a transaction (there the query rejects as well).
db.on('error', (error) => console.error('postgres pool:', error.message));
db.on('connect', (client) => client.on('error', () => {}));

export const bus = createBus({ driver: postgres({ pool: db }), source: SERVICE });

/** Lets running handlers finish, then closes the connections. */
export async function shutdown() {
	await bus.close();
	await db.end();
}
```

- The PostgreSQL driver keeps its tables in the schema `broker_kit` of the same database and
  creates them on first use. Nothing else needs setting up.
- `SERVICE` becomes the `source` of every message, so you can tell who sent what.
- The pool settings make a dead connection fail instead of hang; [PostgreSQL](../drivers/postgres.md#dead-connections)
  explains each.

## Create the tables

<!-- snippet: integration/stands/usage/app/tutorial/schema.ts#tutorial-schema -->

```ts
import type { Pool } from 'pg';

export async function migrate(db: Pool) {
	await db.query(`CREATE TABLE IF NOT EXISTS orders (
		id text PRIMARY KEY,
		email text NOT NULL,
		total numeric NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now()
	)`);
	await db.query(`CREATE TABLE IF NOT EXISTS invoices (
		order_id text PRIMARY KEY REFERENCES orders (id),
		amount numeric NOT NULL
	)`);
}
```

`migrate.ts` runs it once, before the services start:

<!-- snippet: integration/stands/usage/app/tutorial/migrate.ts#tutorial-migrate -->

```ts
import { db } from './bus.ts';
import { migrate } from './schema.ts';

await migrate(db);
await db.end();
```

```sh
node --env-file=.env migrate.ts
```

## The API

`POST /orders` validates the order, then writes the order row and both messages in one transaction:

<!-- snippet: integration/stands/usage/app/tutorial/api.ts#tutorial-api -->

```ts
import { ValidationError } from 'broker-kit';
import { publishIn } from 'broker-kit/postgres';
import { Hono } from 'hono';

import { bus, db } from './bus.ts';
import { orderPlaced, sendConfirmation } from './contracts.ts';

export const app = new Hono();

app.post('/orders', async (c) => {
	const { email, total } = await c.req.json<{ email: string; total: number }>();
	const orderId = crypto.randomUUID();
	try {
		// Validated here, before anything is written.
		const messages = [
			await bus.prepare(sendConfirmation, { orderId, email }),
			await bus.prepare(orderPlaced, { orderId, email, total })
		];
		const client = await db.connect();
		try {
			await client.query('BEGIN');
			await client.query('INSERT INTO orders (id, email, total) VALUES ($1, $2, $3)', [
				orderId,
				email,
				total
			]);
			// Stored in the same transaction: no order without its email, no email without its order.
			await publishIn(client, messages);
			await client.query('COMMIT');
			client.release();
		} catch (error) {
			// Closes the connection, which rolls back: it may be broken, or lead to a server gone read-only.
			client.release(true);
			throw error;
		}
	} catch (error) {
		if (error instanceof ValidationError) {
			return c.json({ errors: error.issues.map((issue) => issue.message) }, 400);
		}
		throw error;
	}
	return c.json({ orderId }, 201);
});

app.get('/health', (c) => c.text('ok'));
```

- `bus.prepare` validates a payload against its contract and builds the message without sending
  it. An invalid email throws a `ValidationError` before the transaction starts, and the client
  gets a 400 with the schema's messages.
- `publishIn` stores the messages through the transaction's client: they become visible to
  workers when the order commits, and vanish with it on a rollback. No order without its email,
  no email for an order that was never stored. This is the transactional outbox, built in; only
  the PostgreSQL driver can do it ([Transactional enqueue](../drivers/postgres.md#transactional-enqueue)).
- `/health` answers once the process is up, for a load balancer or an orchestrator.

`server.ts` starts it, and stops it cleanly on `SIGTERM`:

<!-- snippet: integration/stands/usage/app/tutorial/server.ts#tutorial-server -->

```ts
import { serve } from '@hono/node-server';

import { app } from './api.ts';
import { shutdown } from './bus.ts';

const { PORT = '3000' } = process.env;

const server = serve({ fetch: app.fetch, port: Number(PORT) }, ({ port }) =>
	console.log(`api listening on ${port}`)
);

process.once('SIGTERM', () => {
	// Stop taking requests, let the ones in progress finish, then close the bus and the pool.
	server.close(() => void shutdown());
});
```

## The worker

The handlers live in a module of their own, so that tests can call them. They send email through
`mailer.ts`, a stand-in for your email provider's client that records what it would send:

<!-- snippet: integration/stands/usage/app/tutorial/mailer.ts#tutorial-mailer -->

```ts
// A stand-in for an email provider's client: it records each email in a table, once per
// idempotency key. Replace it with your provider's SDK.
import { db } from './bus.ts';

export const mailer = {
	async send(
		email: { to: string; subject: string; idempotencyKey: string },
		{ signal }: { signal: AbortSignal }
	) {
		signal.throwIfAborted();
		await db.query(
			`CREATE TABLE IF NOT EXISTS sent_emails (key text PRIMARY KEY, "to" text NOT NULL, subject text NOT NULL)`
		);
		await db.query(
			'INSERT INTO sent_emails (key, "to", subject) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING',
			[email.idempotencyKey, email.to, email.subject]
		);
	}
};
```

Then the handlers:

<!-- snippet: integration/stands/usage/app/tutorial/handlers.ts#tutorial-handlers -->

```ts
import type { HandlerContext, PayloadOutput } from 'broker-kit';
import type { orderPlaced, sendConfirmation } from './contracts.ts';

import { db } from './bus.ts';
import { mailer } from './mailer.ts';

export async function emailConfirmation(
	{ orderId, email }: PayloadOutput<typeof sendConfirmation>,
	ctx: HandlerContext
) {
	// The message id is the same on every retry: the provider sends the email once.
	await mailer.send(
		{ to: email, subject: `Your order ${orderId}`, idempotencyKey: ctx.id },
		{ signal: ctx.signal }
	);
}

export async function createInvoice({ orderId, total }: PayloadOutput<typeof orderPlaced>) {
	// A second delivery of the same order inserts nothing.
	await db.query(
		'INSERT INTO invoices (order_id, amount) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING',
		[orderId, total]
	);
}
```

Both are idempotent. Every driver delivers at least once, so a handler can run twice for one
message: after a crash between the work and the acknowledgement, for example. The email provider
gets the message id as its idempotency key, and the invoice has a unique key. `mailer.ts` wraps
your email provider; in the stand it records the emails in a table. More on this in
[Idempotent handlers](../recipes/idempotent-handlers.md).

`worker.ts` runs them:

<!-- snippet: integration/stands/usage/app/tutorial/worker.ts#tutorial-worker -->

```ts
import { bus, shutdown } from './bus.ts';
import { orderPlaced, sendConfirmation } from './contracts.ts';
import { createInvoice, emailConfirmation } from './handlers.ts';

const emails = bus.work(sendConfirmation, emailConfirmation, { concurrency: 10 });
const billing = bus.subscribe(orderPlaced, 'billing', createInvoice, { concurrency: 5 });

await Promise.all([emails.ready, billing.ready]);
console.log('worker ready');

process.once('SIGTERM', () => void shutdown());
```

- `work` runs the job's workers; every worker process shares the job's queue.
- `subscribe(orderPlaced, 'billing', ...)` creates the `billing` group. Another service could
  subscribe with its own group, `analytics` say, and get every order too, without touching this
  code.
- A handler that throws is retried with backoff, 5 attempts by default, then dead-lettered. See
  [Retries and dead letters](./retries-and-dead-letters.md).

## Run it

Start the worker first: an event reaches the groups that exist when it is published, so
`billing` must exist before the first order. In production the worker usually runs long before
any order comes in.

```sh
node --env-file=.env worker.ts
node --env-file=.env server.ts
```

```sh
curl -X POST localhost:3000/orders -H 'content-type: application/json' \
  -d '{"email": "ada@example.com", "total": 42}'
```

The API answers with the order id, and the worker sends the email and writes the invoice within
milliseconds: the driver wakes it with `LISTEN/NOTIFY`. An order with an invalid email gets a 400
and stores nothing.

## Test it

Run the tests against a database of their own, not the one the worker from "Run it" uses: a
running worker takes the jobs the tests count. Create it once (`createdb shop_test`, or
`CREATE DATABASE shop_test` in `psql`) and point a second file at it:

```sh
# .env.test
DATABASE_URL=postgres://shop:shop@localhost:5432/shop_test
```

<!-- snippet: integration/stands/usage/app/tutorial/orders.test.ts#tutorial-test -->

```ts
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';

import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { app } from './api.ts';
import { bus, db, shutdown } from './bus.ts';
import { orderPlaced, sendConfirmation } from './contracts.ts';
import { createInvoice } from './handlers.ts';
import { migrate } from './schema.ts';

before(() => migrate(db));
after(() => shutdown());

const placeOrder = (body: unknown) =>
	app.request('/orders', {
		method: 'POST',
		headers: { 'content-type': 'application/json' },
		body: JSON.stringify(body)
	});

// Counts are compared before and after, so the tests pass again on a database they ran on before.
const waiting = async () => (await bus.stats(sendConfirmation)).waiting;
const orders = async () => (await db.query('SELECT count(*)::int AS n FROM orders')).rows[0]!.n;

test('an order is stored with its confirmation email', async () => {
	const before = await waiting();
	const response = await placeOrder({ email: 'ada@example.com', total: 42 });
	assert.equal(response.status, 201);
	const { orderId } = (await response.json()) as { orderId: string };

	const { rows } = await db.query('SELECT email FROM orders WHERE id = $1', [orderId]);
	assert.deepEqual(rows, [{ email: 'ada@example.com' }]);
	assert.equal(await waiting(), before + 1);
});

test('an invalid email stores nothing', async () => {
	const before = await orders();
	const response = await placeOrder({ email: 'not an email', total: 42 });
	assert.equal(response.status, 400);
	assert.equal(await orders(), before);
});

test('a second delivery of an order makes no second invoice', async () => {
	const orderId = `o-${randomUUID()}`;
	await db.query('INSERT INTO orders (id, email, total) VALUES ($1, $2, $3)', [
		orderId,
		'ada@example.com',
		10
	]);
	const local = createBus({ driver: memory() });
	let handled = 0;
	local.subscribe(orderPlaced, 'billing', async (payload) => {
		await createInvoice(payload);
		handled++;
	});
	const order = { orderId, email: 'ada@example.com', total: 10 };
	await local.publish(orderPlaced, order);
	await local.publish(orderPlaced, order);
	while (handled < 2) await new Promise((resolve) => setTimeout(resolve, 5));
	await local.close();

	const { rows } = await db.query('SELECT count(*)::int AS n FROM invoices WHERE order_id = $1', [
		orderId
	]);
	assert.equal(rows[0]!.n, 1);
});
```

```sh
node --env-file=.env.test --test orders.test.ts
```

- Hono's `app.request` calls the API without a server.
- The API tests run against the real database: the point of the transaction is what PostgreSQL
  does with it. They compare counts before and after, so they pass again on a database they ran
  on before.
- The handler test runs the billing handler on the in-memory driver and delivers the same event
  twice. [Testing](./testing.md) has more: retries without waiting, several processes, broker
  limits.

## Deploy

The API and the worker are separate processes from the same code. Run as many of each as you need:
API replicas share nothing, and worker replicas share the queues, each message going to one of
them.

On `SIGTERM`, which Docker, Kubernetes and systemd send before they stop a process, both stop
cleanly: the API finishes its requests, and the worker stops taking messages and waits for running
handlers, up to `shutdownTimeoutMs` (30 seconds by default). A handler still running after that has
its `ctx.signal` aborted and its message handed back, so another worker runs it. Nothing is lost
either way, but a redelivered message runs again: the reason for idempotent handlers.

- Give the orchestrator more time than the bus: Kubernetes waits
  `terminationGracePeriodSeconds` (30 by default) before it kills, so set it above
  `shutdownTimeoutMs` plus 5 seconds, the most `close()` takes after it.
- In Docker, start Node directly (`CMD ["node", "worker.ts"]`), not through `npm start` or a shell,
  which do not pass `SIGTERM` on.
- Errors the worker recovers from go to `console.error` by default: a consumer's to the bus
  `onError`, those of the PostgreSQL driver's `LISTEN` connection (a lost database connection, for
  example) to `postgres({ onError })`; the RabbitMQ and NATS drivers have an `onError` of their own
  too. Pass your logger to both; see [Errors](../reference/errors.md).
- Watch the dead-letter topics: [Monitoring and alerts](../recipes/monitoring.md).

## Where the bus goes in other frameworks

The rule is the same everywhere: one bus per process, created in a module of its own like
`bus.ts`, imported where messages are sent.

- **Express, Fastify, Koa, NestJS:** send from route handlers exactly as above. Run consumers in a
  worker process, or in the same process if it is small, but always close the bus on `SIGTERM`.
- **Next.js, SvelteKit, Nuxt and other frameworks with hot reload:** the dev server re-runs
  modules on every change, and each run would open a new pool. Keep the bus on `globalThis`
  (`globalThis.bus ??= createBus(...)`) in development. Send from server code only (route
  handlers, server actions, form actions), and run consumers in a separate worker process: a web
  server that the platform starts and stops at will is no place for long-running consumers.
- **Serverless functions:** send, but do not consume; a function ends when its response is sent.
  Run the workers on a server or a container service.
