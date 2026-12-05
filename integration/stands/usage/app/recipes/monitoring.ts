// Recipe: alert on dead letters and on a growing backlog.
import assert from 'node:assert/strict';

import { createBus, defineJob, NonRetryableError } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

const sendEmail = defineJob({ name: 'email.send', schema: z.object({ to: z.string() }) });
const bus = createBus({ driver: memory(), source: 'recipes' });
bus.work(sendEmail, async ({ to }) => {
	if (to.endsWith('@bounce.test')) throw new NonRetryableError('Mailbox does not exist');
});

const alerts: string[] = [];
const pager = { send: async (text: string) => void alerts.push(text) };

// #region monitoring-check
const BACKLOG_LIMIT = 1_000;

async function checkQueues() {
	const queue = await bus.stats(sendEmail);
	const dead = await bus.deadLetters(sendEmail).stats();
	// A letter that a dead-letter consumer is retrying counts as in flight or delayed.
	const letters = dead.waiting + (dead.inFlight ?? 0) + (dead.delayed ?? 0);
	if (letters > 0) await pager.send(`email.send dead letters: ${letters}`);
	if (queue.waiting > BACKLOG_LIMIT) await pager.send(`email.send waiting: ${queue.waiting}`);
}

const monitor = setInterval(() => void checkQueues().catch(console.error), 60_000);
// #endregion

await bus.enqueue(sendEmail, { to: 'ada@bounce.test' });
for (let tries = 0; alerts.length === 0; tries++) {
	assert.ok(tries < 300, 'no alert');
	await checkQueues();
	await new Promise((resolve) => setTimeout(resolve, 10));
}
assert.deepEqual(alerts, ['email.send dead letters: 1']);
clearInterval(monitor);
await bus.close();
console.log('recipes/monitoring: ok');
