// Background jobs on PostgreSQL, end to end: a worker with retries and backoff, a job that fails
// once, a job that never succeeds and becomes a dead letter, a delayed job, a job enqueued in the
// same transaction as a business row, and the requeue of the dead letter after the cause is fixed.
import assert from 'node:assert/strict';

import { createBus, defineJob } from 'broker-kit';
import { postgres, publishIn } from 'broker-kit/postgres';
import { Pool } from 'pg';
import { z } from 'zod';

import { until } from './wait.ts';

const { DATABASE_URL } = process.env;

// The job is defined once; the worker and the producer both import it.
const sendWelcomeEmail = defineJob({
	name: 'email.welcome',
	schema: z.object({ userId: z.string(), email: z.email() }),
	description: 'Send the welcome email to a new user'
});

function connect(source: string) {
	const pool = new Pool({ connectionString: DATABASE_URL, max: 5 });
	const bus = createBus({ driver: postgres({ pool }), source });
	return { pool, bus };
}

// A fake mail server: "flaky" addresses fail once, "broken" ones fail until it is repaired.
let mailOk = false;
const sent: { userId: string; attempt: number; at: number }[] = [];
const failures: string[] = [];

const mailer = connect('mailer');
const worker = mailer.bus.work(
	sendWelcomeEmail,
	async ({ userId, email }, ctx) => {
		const fail = (message: string) => {
			failures.push(`${userId} attempt ${ctx.attempt}`);
			throw new Error(message);
		};
		if (email.startsWith('flaky') && ctx.attempt < 2) fail('SMTP timeout');
		if (email.startsWith('broken') && !mailOk) fail('Mailbox does not exist');
		sent.push({ userId, attempt: ctx.attempt, at: Date.now() });
	},
	{
		concurrency: 2,
		maxAttempts: 3,
		backoff: { baseMs: 500, factor: 2, maxMs: 2000, jitter: false },
		timeoutMs: 10_000
	}
);
await worker.ready;

const signup = connect('signup');
const enqueuedAt = Date.now();
// A plain job.
await signup.bus.enqueue(sendWelcomeEmail, { userId: 'u1', email: 'ada@example.com' });
// Fails once, succeeds on the retry.
await signup.bus.enqueue(sendWelcomeEmail, { userId: 'u2', email: 'flaky.grace@example.com' });
// Never succeeds: three attempts, then a dead letter.
await signup.bus.enqueue(sendWelcomeEmail, { userId: 'u3', email: 'broken.bob@example.com' });
// Delayed: not delivered before three seconds have passed.
await signup.bus.enqueue(
	sendWelcomeEmail,
	{ userId: 'u4', email: 'later@example.com' },
	{ delayMs: 3000 }
);

// Transactional: the user row and the job commit together, or neither exists.
// `prepare` builds the message without sending it; the topic is ready after the sends above.
const message = await signup.bus.prepare(sendWelcomeEmail, {
	userId: 'u5',
	email: 'tx@example.com'
});
const client = await signup.pool.connect();
try {
	await client.query('BEGIN');
	await client.query('CREATE TABLE IF NOT EXISTS example_users (id text PRIMARY KEY, email text)');
	await client.query('INSERT INTO example_users (id, email) VALUES ($1, $2)', [
		'u5',
		'tx@example.com'
	]);
	await publishIn(client, [message], { schema: 'broker_kit' });
	await client.query('COMMIT');
	client.release();
} catch (error) {
	// Closes the connection, which rolls back: it may be broken, or lead to a server gone read-only.
	client.release(true);
	throw error;
}
// The same in a transaction that rolls back: no row and no job.
const rolledBack = await signup.pool.connect();
await rolledBack.query('BEGIN');
await rolledBack.query('INSERT INTO example_users (id, email) VALUES ($1, $2)', [
	'u6',
	'no@example.com'
]);
await publishIn(
	rolledBack,
	[await signup.bus.prepare(sendWelcomeEmail, { userId: 'u6', email: 'no@example.com' })],
	{ schema: 'broker_kit' }
);
await rolledBack.query('ROLLBACK');
rolledBack.release();

const handled = (userId: string) => sent.some((s) => s.userId === userId);
await until(
	() =>
		['u1', 'u2', 'u5'].every(handled) && failures.filter((f) => f.startsWith('u3')).length === 3,
	'the first jobs and the failures of u3',
	20_000
);
assert.equal(sent.find((s) => s.userId === 'u1')?.attempt, 1);
assert.equal(sent.find((s) => s.userId === 'u2')?.attempt, 2);
assert.equal(sent.find((s) => s.userId === 'u5')?.attempt, 1);
assert.deepEqual(
	failures.filter((f) => f.startsWith('u2')),
	['u2 attempt 1']
);
assert.deepEqual(
	failures.filter((f) => f.startsWith('u3')),
	['u3 attempt 1', 'u3 attempt 2', 'u3 attempt 3']
);

await until(() => handled('u4'), 'the delayed job', 20_000);
assert.ok(sent.find((s) => s.userId === 'u4')!.at - enqueuedAt >= 2900, 'u4 waited for its delay');
assert.ok(!handled('u3') && !handled('u6'), 'neither the dead letter nor the rolled-back job ran');
assert.equal((await signup.pool.query('SELECT id FROM example_users ORDER BY id')).rows.length, 1);

// The dead letter is the ops script's business: the mail server is repaired, the letter goes back.
mailOk = true;
const ops = connect('ops');
const reported: string[] = [];
const moved = await ops.bus.deadLetters(sendWelcomeEmail).requeue({
	onLetter: (letter) =>
		reported.push(
			`${new TextDecoder().decode(letter.body)} ${letter.reason} ${letter.attempts} ${letter.error}`
		)
});
assert.equal(moved, 1);
assert.deepEqual(reported, [
	'{"userId":"u3","email":"broken.bob@example.com"} max-attempts 3 Mailbox does not exist'
]);
await until(() => handled('u3'), 'the requeued job', 20_000);
assert.equal(sent.find((s) => s.userId === 'u3')?.attempt, 1);
// The handler has returned; the acknowledgement follows a moment later.
let stats = await signup.bus.stats(sendWelcomeEmail);
for (let i = 0; i < 100 && (stats.inFlight ?? 0) > 0; i++) {
	await new Promise((resolve) => setTimeout(resolve, 50));
	stats = await signup.bus.stats(sendWelcomeEmail);
}
assert.deepEqual(stats, { waiting: 0, inFlight: 0, delayed: 0 });

await Promise.all([mailer.bus.close(), signup.bus.close(), ops.bus.close()]);
await Promise.all([mailer.pool.end(), signup.pool.end(), ops.pool.end()]);
console.log('background-jobs: ok');
