// The events guide on the in-memory driver: fan-out to groups, one consumer per group.
import assert from 'node:assert/strict';

import { createBus } from 'broker-kit';
import { createMemoryServer, memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from './wait.ts';

// #region events-define
import { defineEvent } from 'broker-kit';

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), total: z.number() }),
	description: 'A customer placed an order'
});
// #endregion

assert.equal(orderPlaced.kind, 'event');
assert.equal(orderPlaced.topic, 'order.placed');

const server = createMemoryServer();
const bus = createBus({ driver: memory({ server }), source: 'shop' });
// A second process of the billing service, sharing the broker.
const billingTwo = createBus({ driver: memory({ server }), source: 'billing-2' });

const invoiced: string[] = [];
const invoices = { create: async (orderId: string) => void invoiced.push(orderId) };
const mailed: string[] = [];
const mailer = { orderConfirmation: async (orderId: string) => void mailed.push(orderId) };

// #region events-subscribe
const billing = bus.subscribe(orderPlaced, 'billing', async (event, ctx) => {
	await invoices.create(event.orderId);
});

const mail = bus.subscribe(orderPlaced, 'mail', async (event) => {
	await mailer.orderConfirmation(event.orderId);
});
// #endregion

const billingElsewhere = billingTwo.subscribe(orderPlaced, 'billing', async (event) => {
	await invoices.create(event.orderId);
});
await Promise.all([billing.ready, mail.ready, billingElsewhere.ready]);

// #region events-publish
await bus.publish(orderPlaced, { orderId: 'o-42', total: 99.5 }, { subject: 'o-42' });
// #endregion

// Every group gets the event; within the group, one of the two consumers handles it.
await until(() => invoiced.length > 0 && mailed.length > 0, 'both groups');
await new Promise((resolve) => setTimeout(resolve, 200));
assert.deepEqual(invoiced, ['o-42']);
assert.deepEqual(mailed, ['o-42']);

// A group created after the publish does not get the event.
const late = bus.subscribe(
	orderPlaced,
	'late',
	async (event) => void invoiced.push(`late ${event.orderId}`)
);
await late.ready;
await new Promise((resolve) => setTimeout(resolve, 200));
assert.deepEqual(invoiced, ['o-42']);

// Retries are per group: a failing billing handler does not touch mail.
let attempts = 0;
const flaky = createBus({ driver: memory(), source: 'shop' });
const failing = flaky.subscribe(
	orderPlaced,
	'billing',
	async () => {
		if (++attempts < 2) throw new Error('invoice service down');
	},
	{ backoff: () => 5 }
);
const quiet: string[] = [];
const other = flaky.subscribe(orderPlaced, 'mail', async (event) => void quiet.push(event.orderId));
await Promise.all([failing.ready, other.ready]);
await flaky.publish(orderPlaced, { orderId: 'o-43', total: 1 });
await until(() => attempts === 2 && quiet.length === 1, 'the retry');
assert.deepEqual(quiet, ['o-43']);
assert.deepEqual(await flaky.stats(orderPlaced, 'billing'), {
	waiting: 0,
	inFlight: 0,
	delayed: 0
});

await Promise.all([bus.close(), billingTwo.close(), flaky.close()]);
console.log('events: ok');
