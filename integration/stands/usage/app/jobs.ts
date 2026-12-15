// The jobs guide: every snippet runs on the in-memory driver, with the guide's claims asserted.
import type { Driver, HandlerContext } from 'broker-kit';

import assert from 'node:assert/strict';

import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from './wait.ts';

// #region jobs-define
import { defineJob } from 'broker-kit';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), template: z.string(), retries: z.number().default(0) }),
	description: 'Send a transactional email'
});
// #endregion

assert.equal(sendEmail.kind, 'job');
assert.equal(sendEmail.topic, 'email.send');
assert.throws(() => defineJob({ name: 'Email Send', schema: z.object({}) }));

type Payload = z.output<typeof sendEmail.schema>;
const sent: Payload[] = [];
const mailer = {
	send: async (payload: Payload, _options: { signal: AbortSignal }) => void sent.push(payload)
};

const bus = createBus({ driver: memory(), source: 'jobs-guide' });
const userId = 'u-1';
const payload = { to: 'ada@example.com', template: 'welcome' };

// #region jobs-worker
const worker = bus.work(
	sendEmail,
	async (payload, ctx) => {
		await mailer.send(payload, { signal: ctx.signal });
	},
	{ concurrency: 10, timeoutMs: 60_000 }
);
// #endregion
await worker.ready;

// #region jobs-enqueue
const { id } = await bus.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });
// #endregion

// The id is a UUIDv7, and the handler sees the schema's output type: `retries` is filled in.
assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}$/);
await until(() => sent.length === 1, 'the first email');
assert.deepEqual(sent[0], { to: 'ada@example.com', template: 'welcome', retries: 0 });

// A delayed job with a dedupKey: the second send within the window is dropped.
for (const _ of [1, 2]) {
	// #region jobs-enqueue-options
	await bus.enqueue(sendEmail, payload, { delayMs: 15 * 60_000, dedupKey: `reminder:${userId}` });
	// #endregion
}
assert.deepEqual(await bus.stats(sendEmail), { waiting: 0, inFlight: 0, delayed: 1 });

// `at` and `delayMs` exclude each other; `at` takes a Date or epoch ms.
await assert.rejects(bus.enqueue(sendEmail, payload, { delayMs: 1, at: Date.now() + 1000 }));
await bus.enqueue(sendEmail, payload, { at: new Date(Date.now() + 15 * 60_000) });
assert.equal((await bus.stats(sendEmail)).delayed, 2);

// Invalid payloads throw before anything is sent: the email format is checked at runtime.
await assert.rejects(bus.enqueue(sendEmail, { to: 'nope', template: 'welcome' }), {
	name: 'ValidationError'
});

// What the handler's context holds.
const audit = defineJob({ name: 'audit.log', schema: z.object({ entity: z.string() }) });
let seen: HandlerContext | undefined;
bus.work(audit, async (_payload, ctx) => void (seen = ctx));
await bus.enqueue(audit, { entity: 'user:1' }, { subject: 'user:1' });
await until(() => seen !== undefined, 'the audit job');
assert.equal(seen?.attempt, 1);
assert.equal(seen?.maxAttempts, 5);
assert.ok(seen?.signal instanceof AbortSignal);
assert.equal(seen?.event.source, 'jobs-guide');
assert.equal(seen?.event.type, 'audit.log');
assert.equal(seen?.event.subject, 'user:1');
assert.equal(seen?.headers['ce-type'], 'audit.log');
assert.equal(seen?.id, seen?.event.id);

// The same contract with TypeBox, through typebox-standard-schema.
// #region jobs-typebox
import { Type } from 'typebox-standard-schema';

const resizeImage = defineJob({
	name: 'image.resize',
	schema: Type.Object({
		url: Type.String({ format: 'uri' }),
		width: Type.Integer({ minimum: 1 }),
		format: Type.Enum(['webp', 'png'], { default: 'webp' })
	})
});
// #endregion

const resized: { url: string; width: number; format: 'webp' | 'png' }[] = [];
bus.work(resizeImage, async (job) => void resized.push(job));
await bus.enqueue(resizeImage, { url: 'https://example.com/a.jpg', width: 640 });
await until(() => resized.length === 1, 'the TypeBox job');
assert.deepEqual(resized[0], { url: 'https://example.com/a.jpg', width: 640, format: 'webp' });
await assert.rejects(bus.enqueue(resizeImage, { url: 'https://example.com/a.jpg', width: 0 }), {
	name: 'ValidationError'
});

// A message prepared for a transaction is validated and built, not sent.
const prepared = await bus.prepare(sendEmail, payload);
assert.equal(prepared.topic, 'email.send');
assert.equal(prepared.headers['ce-type'], 'email.send');
assert.deepEqual(JSON.parse(new TextDecoder().decode(prepared.body)), { ...payload, retries: 0 });

// Limits of the driver are checked at the call.
const base = memory();
const limited: Driver = {
	...base,
	capabilities: { ...base.capabilities, maxDelayMs: 1000, dedup: null, maxMessageBytes: 200 }
};
const strict = createBus({ driver: limited });
await assert.rejects(strict.enqueue(sendEmail, payload, { delayMs: 5000 }), /delay/i);
await assert.rejects(strict.enqueue(sendEmail, payload, { dedupKey: 'x' }), /dedup/i);
await assert.rejects(strict.enqueue(sendEmail, { ...payload, template: 'x'.repeat(300) }), /byte/i);
await strict.close();

// Errors the worker recovers from go to `onError`: here the delivery stream fails once.
const logged: { error: unknown; topic: string; group: string; phase: string }[] = [];
const logger = { warn: (entry: (typeof logged)[number]) => void logged.push(entry) };
const inner = memory();
let failed = false;
const driver: Driver = {
	...inner,
	consume: (subscription, signal) => {
		if (failed) return inner.consume(subscription, signal);
		failed = true;
		return (async function* () {
			throw new Error('stream lost');
		})();
	}
};
const watched = (() => {
	// #region jobs-on-error
	const bus = createBus({
		driver,
		onError: (error, { topic, group, phase }) => logger.warn({ error, topic, group, phase })
	});
	// #endregion
	return bus;
})();
const recovered: string[] = [];
watched.work(sendEmail, async ({ to }) => void recovered.push(to));
await until(() => logged.length === 1, 'the error report');
assert.equal(logged[0]?.phase, 'consume');
assert.equal(logged[0]?.topic, 'email.send');
assert.equal(logged[0]?.group, 'default');
await watched.enqueue(sendEmail, payload);
await until(() => recovered.length === 1, 'the job after the reconnect');
await watched.close();

// Shutdown: SIGTERM closes the bus, which ends every worker.
// #region jobs-shutdown
process.on('SIGTERM', () => void bus.close());
// #endregion
process.emit('SIGTERM');
await Promise.all([worker.done, bus.close()]);
process.removeAllListeners('SIGTERM');
console.log('jobs: ok');
