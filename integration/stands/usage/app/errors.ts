// The errors reference: what a send throws, and what a timed-out handler leaves in its dead letter.
import type { DeadLetter } from 'broker-kit';

import assert from 'node:assert/strict';

import { createBus, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from './wait.ts';

const sendWelcome = defineJob({ name: 'email.welcome', schema: z.object({ to: z.email() }) });
const renderReport = defineJob({ name: 'report.render', schema: z.object({ id: z.string() }) });

const bus = createBus({ driver: memory(), source: 'errors' });

// #region errors-validation
import { ValidationError } from 'broker-kit';

export async function signUp(form: { email: string }) {
	try {
		await bus.enqueue(sendWelcome, { to: form.email });
		return { status: 202 };
	} catch (error) {
		if (error instanceof ValidationError) {
			return { status: 400, errors: error.issues.map((issue) => issue.message) };
		}
		throw error;
	}
}
// #endregion

assert.deepEqual(await signUp({ email: 'ada@example.com' }), { status: 202 });
const rejected = await signUp({ email: 'not an email' });
assert.equal(rejected.status, 400);
assert.equal(rejected.errors?.length, 1);

// A renderer that honours the signal, like fetch or a database driver does.
const reports = {
	render: (_id: string, { signal }: { signal: AbortSignal }) =>
		new Promise<void>((_resolve, reject) => {
			signal.addEventListener('abort', () => reject(signal.reason), { once: true });
		})
};

// #region errors-timeout
bus.work(
	renderReport,
	async ({ id }, ctx) => {
		await reports.render(id, { signal: ctx.signal });
	},
	{ timeoutMs: 50, maxAttempts: 1 }
);
// #endregion

const letters: DeadLetter[] = [];
bus.deadLetters(renderReport).consume((letter) => void letters.push(letter));
await bus.enqueue(renderReport, { id: 'r-1' });
await until(() => letters.length === 1, 'the timed-out report');
assert.equal(letters[0]!.reason, 'max-attempts');
assert.equal(letters[0]!.error, 'The handler timed out after 50 ms');

// Errors a send throws before anything reaches the broker.
await assert.rejects(
	bus.enqueue(renderReport, { id: 'x' }, { delayMs: 10, at: Date.now() }),
	TypeError
);
await assert.rejects(bus.enqueue(renderReport, { id: 'x' }, { delayMs: -1 }), RangeError);

await bus.close();
await assert.rejects(bus.enqueue(renderReport, { id: 'x' }), /The bus is closed/);
console.log('errors: ok');
