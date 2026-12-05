// The retries and dead letters guide on the in-memory driver: the outcome table, backoff, reading
// and requeueing dead letters.
import type { DeadLetter, Driver } from 'broker-kit';

import assert from 'node:assert/strict';

import { createBus, defineEvent, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from './wait.ts';

const sendEmail = defineJob({ name: 'email.send', schema: z.object({ to: z.string() }) });
const chargeCard = defineJob({ name: 'card.charge', schema: z.object({ card: z.string() }) });
const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string() })
});

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

const letters: DeadLetter[] = [];
const handler = async (letter: DeadLetter) => void letters.push(letter);
const alerted: string[] = [];
const alerts = { notify: async (message: string) => void alerted.push(message) };

const driver = memory();
const bus = createBus({ driver, source: 'retries' });

// A declined card: not worth a retry.
let charges = 0;
const payments = {
	charge: async (_payload: { card: string }) => ({
		declined: true,
		code: 'insufficient_funds',
		n: ++charges
	})
};

// #region retries-non-retryable
import { NonRetryableError } from 'broker-kit';

bus.work(chargeCard, async (payload) => {
	const result = await payments.charge(payload);
	if (result.declined) throw new NonRetryableError(`Card declined: ${result.code}`);
});
// #endregion

// Reading dead letters: the card job lands in `card.charge.default.dlq`.
// #region retries-consume
bus.deadLetters(sendEmail).consume(async (letter) => {
	await alerts.notify(`email.send failed: ${letter.reason}: ${letter.error}`);
});

bus.deadLetters(orderPlaced, 'billing').consume(handler); // events: name the group
// #endregion
bus.deadLetters(chargeCard).consume(handler);

await bus.enqueue(chargeCard, { card: '4242' });
await until(() => letters.length === 1, 'the declined card');
const [declined] = letters;
assert.equal(charges, 1, 'a non-retryable error is not retried');
assert.equal(declined?.reason, 'non-retryable');
assert.equal(declined?.error, 'Card declined: insufficient_funds');
assert.equal(declined?.attempts, 1);
assert.equal(declined?.group, 'default');
assert.ok(declined?.at instanceof Date);
assert.deepEqual(JSON.parse(new TextDecoder().decode(declined?.body)), { card: '4242' });
assert.equal(declined?.headers['bk-dead-letter-reason'], 'non-retryable');
assert.equal(declined?.headers['ce-type'], 'card.charge');

// A handler that throws is retried, then dead-lettered with `max-attempts`.
let tries = 0;
bus.work(
	sendEmail,
	async () => {
		tries++;
		throw new Error('smtp down');
	},
	{ maxAttempts: 3, backoff: () => 5 }
);
await bus.enqueue(sendEmail, { to: 'ada@example.com' });
await until(() => alerted.length === 1, 'the alert');
assert.equal(tries, 3);
assert.equal(alerted[0], 'email.send failed: max-attempts: smtp down');

// A body nobody can parse is dead-lettered at once, without calling the handler.
let called = 0;
const parsed = bus.subscribe(orderPlaced, 'billing', async () => void called++);
await parsed.ready;
await driver.publish([
	{
		id: 'bad-1',
		topic: 'order.placed',
		headers: {
			'ce-specversion': '1.0',
			'ce-id': 'bad-1',
			'ce-source': 'x',
			'ce-type': 'order.placed',
			'content-type': 'application/json'
		},
		body: new TextEncoder().encode('not json')
	}
]);
await until(() => letters.length === 2, 'the invalid message');
assert.equal(letters[1]?.reason, 'invalid-message');
assert.equal(called, 0);

// Backoff: an object or a function.
{
	const job = defineJob({ name: 'backoff.demo', schema: z.object({}) });
	const handler = async () => {};
	// #region retries-backoff
	bus.work(job, handler, { backoff: { baseMs: 500, factor: 3, maxMs: 60_000, jitter: true } });
	bus.work(job, handler, { backoff: (attempt) => attempt * 10_000 });
	// #endregion

	// A delay the driver cannot honour fails when the worker is created.
	const base = memory();
	const limited: Driver = { ...base, capabilities: { ...base.capabilities, maxDelayMs: 1000 } };
	const strict = createBus({ driver: limited });
	assert.throws(() => strict.work(job, handler, { backoff: () => 5000 }), /delay/i);
}

await bus.close();

/** Dead letters of a job that failed while `broken` was set, and what happens on requeue. */
async function requeueDemo() {
	const bus = createBus({ driver: memory(), source: 'retries' });
	let broken = true;
	const handled: { to: string; attempt: number; headers: Record<string, string> }[] = [];
	bus.work(
		sendEmail,
		async ({ to }, ctx) => {
			if (broken) throw new Error('smtp down');
			handled.push({ to, attempt: ctx.attempt, headers: ctx.headers });
		},
		{ maxAttempts: 1 }
	);
	const sentIds = [];
	for (const to of ['a@example.com', 'b@example.com', 'c@example.com']) {
		sentIds.push((await bus.enqueue(sendEmail, { to })).id);
	}
	await sleep(300);
	broken = false;

	// #region retries-requeue
	const jobs = await bus.deadLetters(sendEmail).requeue({ limit: 100 });
	const events = await bus.deadLetters(orderPlaced, 'billing').requeue();
	// #endregion

	assert.equal(jobs, 3);
	assert.equal(events, 0);
	await until(() => handled.length === 3, 'the requeued jobs');
	for (const message of handled) {
		assert.equal(message.attempt, 1, 'attempts start at 1 again');
		assert.ok(!sentIds.includes(message.headers['ce-id']!), 'a new ce-id');
		assert.ok(sentIds.includes(message.headers['bk-requeued-from']!), 'the original id');
		assert.equal(message.headers['bk-dead-letter-reason'], undefined);
	}
	await bus.close();
}

/** `onLetter` reports each dead letter as it goes back to the group that failed it. */
async function requeueReport() {
	const bus = createBus({ driver: memory(), source: 'retries' });
	let broken = true;
	const handled: string[] = [];
	bus.work(
		sendEmail,
		async ({ to }) => {
			if (broken) throw new Error('smtp down');
			handled.push(to);
		},
		{ maxAttempts: 1 }
	);
	const { id } = await bus.enqueue(sendEmail, { to: 'ada@example.com' });
	await sleep(300);
	broken = false;

	const logged: unknown[][] = [];
	const log = console.log;
	console.log = (...args) => void logged.push(args);
	try {
		// #region retries-requeue-report
		await bus.deadLetters(sendEmail).requeue({
			onLetter: (letter) => console.log(letter.id, letter.reason, letter.error)
		});
		// #endregion
	} finally {
		console.log = log;
	}
	assert.equal(logged.length, 1);
	assert.equal(logged[0]?.[0], id, 'the dead letter keeps the original id');
	assert.deepEqual(logged[0]?.slice(1), ['max-attempts', 'smtp down']);
	await until(() => handled.length === 1, 'the requeued job');
	await bus.close();
}

/** An event goes back to the one group that failed it; the others do not get it twice. */
async function requeueEvent() {
	const bus = createBus({ driver: memory(), source: 'retries' });
	let broken = true;
	const billing: string[] = [];
	const mail: string[] = [];
	const a = bus.subscribe(
		orderPlaced,
		'billing',
		async ({ orderId }) => {
			if (broken) throw new Error('ledger locked');
			billing.push(orderId);
		},
		{ maxAttempts: 1 }
	);
	const b = bus.subscribe(orderPlaced, 'mail', async ({ orderId }) => void mail.push(orderId));
	await Promise.all([a.ready, b.ready]);
	await bus.publish(orderPlaced, { orderId: 'o-1' });
	await until(() => mail.length === 1, 'the mail group');
	await sleep(200);
	broken = false;

	assert.equal(await bus.deadLetters(orderPlaced, 'billing').requeue(), 1);
	await until(() => billing.length === 1, 'the requeued event');
	await sleep(200);
	assert.deepEqual(mail, ['o-1'], 'the other group does not get it a second time');
	await bus.close();
}

await requeueDemo();
await requeueReport();
await requeueEvent();
console.log('retries: ok');
