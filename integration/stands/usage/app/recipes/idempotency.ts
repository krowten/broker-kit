// Recipe: handlers that a second delivery of the same message cannot harm.
import assert from 'node:assert/strict';

import { createBus, defineEvent, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import pg from 'pg';
import { z } from 'zod';

import { until } from '../wait.ts';

const { DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit' } = process.env;

const db = new pg.Pool({ connectionString: DATABASE_URL });
await db.query('CREATE TABLE invoices (order_id text PRIMARY KEY, amount numeric NOT NULL)');

const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), total: z.number() })
});
const chargeCard = defineJob({
	name: 'card.charge',
	schema: z.object({ orderId: z.string(), amount: z.number() })
});
const bus = createBus({ driver: memory(), source: 'recipes' });

// #region idempotency-unique-key
bus.subscribe(orderPlaced, 'billing', async ({ orderId, total }) => {
	// A second delivery of the same order inserts nothing.
	await db.query(
		'INSERT INTO invoices (order_id, amount) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING',
		[orderId, total]
	);
});
// #endregion

// A payment provider that, like Stripe, returns the first result for a repeated idempotency key.
const charged = new Map<string, number>();
const payments = {
	charge: async (amount: number, { idempotencyKey }: { idempotencyKey: string }) => {
		if (!charged.has(idempotencyKey)) charged.set(idempotencyKey, amount);
	}
};

// #region idempotency-provider-key
bus.work(chargeCard, async ({ orderId, amount }) => {
	// The same for every delivery, every retry, and a requeue of this order's charge.
	await payments.charge(amount, { idempotencyKey: `charge:${orderId}` });
});
// #endregion

// The same event twice, as at-least-once delivery may do: one invoice.
await bus.publish(orderPlaced, { orderId: 'o-1', total: 42 });
await bus.publish(orderPlaced, { orderId: 'o-1', total: 42 });
// Wait until billing has handled both deliveries.
for (let tries = 0; ; tries++) {
	const { waiting, inFlight = 0 } = await bus.stats(orderPlaced, 'billing');
	if (waiting + inFlight === 0) break;
	assert.ok(tries < 500, 'billing did not finish');
	await new Promise((resolve) => setTimeout(resolve, 10));
}
const { rows } = await db.query('SELECT count(*)::int AS n FROM invoices');
assert.equal(rows[0]!.n, 1);

// #region idempotency-dedup-key
// A double-clicked "pay" button: the second job within the dedup window is dropped.
await bus.enqueue(chargeCard, { orderId: 'o-1', amount: 42 }, { dedupKey: 'charge:o-1' });
await bus.enqueue(chargeCard, { orderId: 'o-1', amount: 42 }, { dedupKey: 'charge:o-1' });
// #endregion
await until(() => charged.size === 1, 'one charge');
assert.deepEqual((await bus.stats(chargeCard)).waiting, 0);

await bus.close();
await db.end();
console.log('recipes/idempotency: ok');
