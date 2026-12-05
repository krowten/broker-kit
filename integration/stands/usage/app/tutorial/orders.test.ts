// The tutorial's tests: the API against the real database, the handlers on the in-memory driver.
// #region tutorial-test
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
// #endregion
