// Several buses on one MemoryServer behave like processes on one broker.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createBus } from 'broker-kit';

import { sendEmail } from './contracts.ts';

// #region memory-server
import { createMemoryServer, memory } from 'broker-kit/memory';

const server = createMemoryServer();
const api = createBus({ driver: memory({ server }), source: 'api' });
const worker = createBus({ driver: memory({ server }), source: 'worker' });
// #endregion

test('a job enqueued by one bus is handled by the other', async () => {
	const seen: { to: string; source: string }[] = [];
	await worker.work(
		sendEmail,
		async ({ to }, ctx) => void seen.push({ to, source: ctx.event.source })
	).ready;
	await api.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });
	for (let i = 0; i < 200 && !seen.length; i++) await new Promise((r) => setTimeout(r, 5));
	assert.deepEqual(seen, [{ to: 'ada@example.com', source: 'api' }]);

	// Closing one driver does not stop the others.
	await api.close();
	await worker.enqueue(sendEmail, { to: 'grace@example.com', template: 'welcome' });
	for (let i = 0; i < 200 && seen.length < 2; i++) await new Promise((r) => setTimeout(r, 5));
	assert.equal(seen.length, 2);
	await worker.close();
});
