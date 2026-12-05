// The testing guide: a test of a handler against the in-memory driver, run by Node's test runner.
// #region testing-first-test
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
// #endregion

// #region testing-wait-for
async function waitFor(check: () => boolean, ms = 2000) {
	const deadline = Date.now() + ms;
	while (!check()) {
		if (Date.now() > deadline) throw new Error('timed out');
		await new Promise((resolve) => setTimeout(resolve, 5));
	}
}
// #endregion

test('a failing handler is retried within milliseconds', async () => {
	let calls = 0;
	const handler = async () => {
		if (++calls < 3) throw new Error('smtp down');
	};

	// #region testing-short-backoff
	bus.work(sendEmail, handler, { backoff: () => 5, maxAttempts: 3 });
	// #endregion

	await bus.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });
	await waitFor(() => calls === 3);
	assert.deepEqual(await bus.stats(sendEmail), { waiting: 0, inFlight: 0, delayed: 0 });
});

test('dead letters are readable', async () => {
	const reasons: (string | undefined)[] = [];
	bus.work(
		sendEmail,
		async () => {
			throw new Error('smtp down');
		},
		{ backoff: () => 5, maxAttempts: 2 }
	);
	bus.deadLetters(sendEmail).consume(async (letter) => void reasons.push(letter.reason));
	await bus.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });
	await waitFor(() => reasons.length === 1);
	assert.deepEqual(reasons, ['max-attempts']);
});
