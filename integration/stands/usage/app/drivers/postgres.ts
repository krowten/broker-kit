// The PostgreSQL driver page: setup, a job published inside a transaction with `publishIn`, and a
// job enqueued with the SQL function `broker_kit.enqueue`.
import assert from 'node:assert/strict';

import { createBus, defineJob } from 'broker-kit';
import { z } from 'zod';

import { until } from '../wait.ts';
import { exercise } from './exercise.ts';

// #region postgres-setup
import { postgres } from 'broker-kit/postgres';
import { Pool } from 'pg';

const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 10 });
const driver = postgres({ pool });
// #endregion

await exercise(driver, 'postgres');

const processOrder = defineJob({
	name: 'usage.postgres.order',
	schema: z.object({ orderId: z.string(), total: z.number() })
});
const bus = createBus({ driver: postgres({ pool }), source: 'usage-postgres' });
const processed: string[] = [];
const worker = bus.work(processOrder, async ({ orderId }) => void processed.push(orderId));
await worker.ready;
await pool.query('CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, total numeric)');

const orderId = 'o-1';
const total = 10;

// #region postgres-publish-in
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
// #endregion

await until(() => processed.includes('o-1'), 'the committed order');
assert.equal((await pool.query('SELECT id FROM orders WHERE id = $1', ['o-1'])).rowCount, 1);

// A rolled-back transaction leaves neither the row nor the job.
const rolledBack = await pool.connect();
await rolledBack.query('BEGIN');
await rolledBack.query('INSERT INTO orders (id, total) VALUES ($1, $2)', ['o-2', 20]);
await publishIn(rolledBack, [await bus.prepare(processOrder, { orderId: 'o-2', total: 20 })]);
await rolledBack.query('ROLLBACK');
rolledBack.release();
await new Promise((resolve) => setTimeout(resolve, 500));
assert.deepEqual(processed, ['o-1']);
assert.equal((await pool.query('SELECT id FROM orders WHERE id = $1', ['o-2'])).rowCount, 0);

// A job enqueued with the SQL function, as a service in another language would; the worker above
// validates it against the same schema.
// #region postgres-sql-enqueue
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
// #endregion
await until(() => processed.includes('o-3'), 'the job enqueued from SQL');
assert.match(rows[0].id, /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
// The same dedup_key again: dropped, like a second bus.enqueue with that key.
await pool.query(
	`SELECT broker_kit.enqueue('usage.postgres.order', $1::jsonb, 'billing-service', dedup_key => 'order-o-3')`,
	[JSON.stringify({ orderId: 'o-3', total: 30 })]
);
await new Promise((resolve) => setTimeout(resolve, 500));
assert.deepEqual(processed, ['o-1', 'o-3']);

await bus.close();
await pool.end();

// The same setup with the timeouts the page's "Dead connections" section asks for.
{
	// #region postgres-pool-timeouts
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
	// #endregion
	await exercise(driver, 'postgres-timeouts');
	await pool.end();
}
console.log('postgres: ok');
