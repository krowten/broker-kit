import type { Capabilities, Driver } from '../driver.ts';
import type { BusOptions, DeadLetter, HandlerContext } from './bus.ts';
import type { ConsumerErrorContext } from './consumer.ts';
import type { Middleware } from './middleware.ts';

import { sleep } from 'bun';
import { afterEach, describe, expect, spyOn, test } from 'bun:test';
import { Type } from 'typebox-standard-schema';
import * as v from 'valibot';
import { z } from 'zod';

import { defineEvent, defineJob } from '../contract.ts';
import { deadLetterTopic } from '../driver.ts';
import { createMemoryServer, memory } from '../drivers/memory/index.ts';
import { createBus, JOB_GROUP } from './bus.ts';
import { NonRetryableError, ValidationError } from './errors.ts';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), retries: z.number().int().default(0) })
});
const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string() })
});
const quick = { backoff: () => 5 };

const buses: Array<{ close(): Promise<void> }> = [];
afterEach(async () => {
	await Promise.all(buses.splice(0).map((bus) => bus.close()));
});

function bus(options: Omit<BusOptions, 'driver'> & { driver?: Driver } = {}) {
	const { driver = memory(), ...rest } = options;
	const created = createBus({ driver, source: 'test-service', ...rest });
	buses.push(created);
	return created;
}

async function until(check: () => boolean, ms = 2000): Promise<void> {
	const deadline = Date.now() + ms;
	while (!check()) {
		if (Date.now() > deadline) throw new Error('Timed out waiting for a condition');
		await sleep(5);
	}
}

/** A memory driver with some capabilities replaced. */
function tight(capabilities: Partial<Capabilities>): Driver {
	const driver = memory();
	return { ...driver, capabilities: { ...driver.capabilities, ...capabilities } };
}

/** Collects dead letters of a contract. */
function deadLetters(
	b: ReturnType<typeof bus>,
	contract: Parameters<typeof b.deadLetters>[0],
	group?: string
) {
	const letters: DeadLetter[] = [];
	b.deadLetters(contract, group).consume((letter) => void letters.push(letter));
	return letters;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

describe('round trip', () => {
	const schemas = {
		zod: z.object({ name: z.string(), count: z.number() }),
		valibot: v.object({ name: v.string(), count: v.number() }),
		typebox: Type.Object({ name: Type.String(), count: Type.Number() })
	};
	for (const [library, schema] of Object.entries(schemas)) {
		test(library, async () => {
			const job = defineJob({ name: `report.${library}`, schema });
			const b = bus();
			const received: Array<[unknown, HandlerContext]> = [];
			b.work(job, (payload, ctx) => void received.push([payload, ctx]));
			const { id } = await b.enqueue(job, { name: 'weekly', count: 3 });
			await until(() => received.length === 1);
			const [payload, ctx] = received[0]!;
			expect(payload).toEqual({ name: 'weekly', count: 3 });
			expect(ctx.id).toBe(id);
			expect(ctx.attempt).toBe(1);
			expect(ctx.maxAttempts).toBe(5);
			expect(ctx.event).toMatchObject({ id, source: 'test-service', type: `report.${library}` });
			expect(ctx.event.time).toBeInstanceOf(Date);
			expect(ctx.headers['content-type']).toBe('application/json');
		});
	}

	test('handlers get the schema output, senders pass the input', async () => {
		const b = bus();
		const received: unknown[] = [];
		b.work(sendEmail, (payload) => void received.push(payload));
		await b.enqueue(sendEmail, { to: 'a@example.com' }, { subject: 'user-1' });
		await until(() => received.length === 1);
		expect(received[0]).toEqual({ to: 'a@example.com', retries: 0 });
	});
});

describe('validation', () => {
	test('an invalid payload is rejected on send and nothing is published', async () => {
		const driver = memory();
		const b = bus({ driver });
		const error = await b.enqueue(sendEmail, { to: 'not-an-email' }).catch((e) => e);
		expect(error).toBeInstanceOf(ValidationError);
		expect(error.issues[0].path).toEqual(['to']);
		expect(await driver.stats!(sendEmail.topic, JOB_GROUP)).toEqual({
			waiting: 0,
			inFlight: 0,
			delayed: 0
		});
	});

	test('an invalid payload on receive is dead-lettered without retries', async () => {
		const driver = memory();
		const b = bus({ driver });
		const calls: unknown[] = [];
		b.work(sendEmail, (payload) => void calls.push(payload), quick);
		const letters = deadLetters(b, sendEmail);
		await driver.ensure({ topics: [{ name: sendEmail.topic, groups: [JOB_GROUP] }] });
		const id = crypto.randomUUID();
		await driver.publish([
			{
				id,
				topic: sendEmail.topic,
				headers: {
					'ce-specversion': '1.0',
					'ce-id': id,
					'ce-source': 'elsewhere',
					'ce-type': sendEmail.name,
					'content-type': 'application/json'
				},
				body: encoder.encode('{"to":42}')
			}
		]);
		await until(() => letters.length === 1);
		expect(calls).toEqual([]);
		expect(letters[0]).toMatchObject({ id, reason: 'invalid-message', attempts: 1 });
	});
});

describe('retries and dead letters', () => {
	test('a failing handler is retried with the next attempt number', async () => {
		const b = bus();
		const attempts: number[] = [];
		b.work(
			sendEmail,
			(_, ctx) => {
				attempts.push(ctx.attempt);
				if (ctx.attempt < 3) throw new Error('smtp down');
			},
			quick
		);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => attempts.length === 3);
		await sleep(30);
		expect(attempts).toEqual([1, 2, 3]);
	});

	test('NonRetryableError dead-letters at once', async () => {
		const b = bus();
		const attempts: number[] = [];
		b.work(
			sendEmail,
			(_, ctx) => {
				attempts.push(ctx.attempt);
				throw new NonRetryableError('unknown recipient');
			},
			quick
		);
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => letters.length === 1);
		expect(attempts).toEqual([1]);
		expect(letters[0]).toMatchObject({ reason: 'non-retryable', error: 'unknown recipient' });
	});

	test('an error message on several lines reaches the dead letter on one line', async () => {
		const b = bus();
		b.work(sendEmail, (payload) => {
			// A message cut at 1 KiB right after a space ends without it.
			if (payload.to === 'long@example.com') throw new NonRetryableError(`${'x'.repeat(1023)} y`);
			throw new NonRetryableError(' unknown recipient\n\n\tat send (mail.ts:1)\r\n');
		});
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await b.enqueue(sendEmail, { to: 'long@example.com' });
		await until(() => letters.length === 2);
		expect(letters[0]).toMatchObject({
			reason: 'non-retryable',
			error: 'unknown recipient at send (mail.ts:1)'
		});
		expect(letters[1]!.error).toBe('x'.repeat(1023));
	});

	test('after maxAttempts the message goes to the dead-letter topic with headers', async () => {
		const b = bus();
		const attempts: number[] = [];
		b.work(
			sendEmail,
			(_, ctx) => {
				attempts.push(ctx.attempt);
				throw new Error('x'.repeat(5000));
			},
			{ ...quick, maxAttempts: 3 }
		);
		const letters = deadLetters(b, sendEmail);
		const { id } = await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => letters.length === 1);
		expect(attempts).toEqual([1, 2, 3]);
		const [letter] = letters;
		expect(letter).toMatchObject({ id, reason: 'max-attempts', attempts: 3, group: JOB_GROUP });
		expect(letter!.error).toBe('x'.repeat(1024));
		expect(letter!.at).toBeInstanceOf(Date);
		expect(letter!.headers['ce-id']).toBe(id);
		expect(letter!.headers['bk-dead-letter-reason']).toBe('max-attempts');
		expect(JSON.parse(decoder.decode(letter!.body))).toEqual({ to: 'a@example.com', retries: 0 });
	});

	test('a poison message over maxAttempts never reaches the handler', async () => {
		const inner = memory();
		// Stands for a message that crashed the process on every earlier delivery.
		const crashedBefore: Driver = {
			...inner,
			async *consume(sub, signal) {
				for await (const delivery of inner.consume(sub, signal)) {
					yield sub.group === JOB_GROUP ? { ...delivery, attempt: delivery.attempt + 3 } : delivery;
				}
			}
		};
		const b = bus({ driver: crashedBefore });
		const calls: unknown[] = [];
		b.work(sendEmail, (payload) => void calls.push(payload), { ...quick, maxAttempts: 3 });
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => letters.length === 1);
		expect(calls).toEqual([]);
		expect(letters[0]).toMatchObject({ reason: 'max-attempts', attempts: 4 });
	});

	test('a handler that runs over timeoutMs is aborted and counts as a failure', async () => {
		const b = bus();
		let reason: unknown;
		b.work(
			sendEmail,
			(_, ctx) =>
				new Promise<void>((resolve) =>
					ctx.signal.addEventListener('abort', () => {
						reason = ctx.signal.reason;
						resolve();
					})
				),
			{ ...quick, maxAttempts: 1, timeoutMs: 30 }
		);
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => letters.length === 1);
		expect((reason as Error).name).toBe('HandlerTimeoutError');
		expect(letters[0]!.error).toContain('timed out after 30 ms');
	});

	test('timeoutMs also bounds a consume middleware and an async schema that never finish', async () => {
		const hang = new Promise<never>(() => {});
		const stuck = bus({ middleware: [{ consume: () => hang }] });
		const handled: unknown[] = [];
		stuck.work(sendEmail, (p) => void handled.push(p), { ...quick, maxAttempts: 1, timeoutMs: 30 });
		const stuckLetters = deadLetters(stuck, sendEmail);
		await stuck.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => stuckLetters.length === 1);
		expect(stuckLetters[0]).toMatchObject({ reason: 'max-attempts' });
		expect(stuckLetters[0]!.error).toContain('timed out after 30 ms');
		expect(handled).toEqual([]);

		// Hangs only once the message is sent: the sender validates with the same schema.
		let hanging = false;
		const slowJob = defineJob({
			name: 'email.slow-schema',
			schema: {
				'~standard': {
					version: 1,
					vendor: 'test',
					validate: (value: unknown) => (hanging ? hang : { value })
				}
			}
		});
		const slow = bus();
		await slow.enqueue(slowJob, {});
		hanging = true;
		const ran: unknown[] = [];
		slow.work(slowJob, (p) => void ran.push(p), { ...quick, maxAttempts: 2, timeoutMs: 30 });
		const slowLetters = deadLetters(slow, slowJob);
		await until(() => slowLetters.length === 1);
		// Retried like any timeout, not dead-lettered at once as an invalid message.
		expect(slowLetters[0]).toMatchObject({ reason: 'max-attempts', attempts: 2 });
		expect(ran).toEqual([]);
	});

	test('next() rejects in a consume middleware when the handler runs out of time', async () => {
		const seen: string[] = [];
		const b = bus({
			middleware: [
				{
					async consume(_, next) {
						try {
							await next();
						} catch (error) {
							seen.push((error as Error).name);
							throw error;
						} finally {
							seen.push('released');
						}
					}
				}
			]
		});
		// Ignores ctx.signal, like a handler stuck in someone else's code.
		b.work(sendEmail, () => new Promise<void>(() => {}), {
			...quick,
			maxAttempts: 1,
			timeoutMs: 30
		});
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => letters.length === 1);
		expect(seen).toEqual(['HandlerTimeoutError', 'released']);
	});

	test('no consume middleware starts for a delivery whose validation finished too late', async () => {
		let late = false;
		const slowJob = defineJob({
			name: 'email.late-schema',
			schema: {
				'~standard': {
					version: 1,
					vendor: 'test',
					validate: async (value: unknown) => {
						if (late) await new Promise((resolve) => setTimeout(resolve, 80));
						return { value };
					}
				}
			}
		});
		const started: unknown[] = [];
		const b = bus({
			middleware: [{ consume: (ctx, next) => (started.push(ctx.attempt), next()) }]
		});
		await b.enqueue(slowJob, {});
		late = true;
		b.work(slowJob, () => {}, { ...quick, maxAttempts: 1, timeoutMs: 30 });
		const letters = deadLetters(b, slowJob);
		await until(() => letters.length === 1);
		await new Promise((resolve) => setTimeout(resolve, 120));
		expect(started).toEqual([]);
	});

	test('dead letters can be requeued to the job topic', async () => {
		const b = bus();
		const seen: Array<{ attempt: number; headers: Record<string, string> }> = [];
		let healthy = false;
		b.work(
			sendEmail,
			(_, ctx) => {
				seen.push({ attempt: ctx.attempt, headers: ctx.headers });
				if (!healthy) throw new NonRetryableError('broken');
			},
			quick
		);
		const first = await b.enqueue(sendEmail, { to: 'a@example.com' });
		await b.enqueue(sendEmail, { to: 'b@example.com' });
		await until(() => seen.length === 2);
		await sleep(20);
		healthy = true;
		expect(await b.deadLetters(sendEmail).stats()).toMatchObject({ waiting: 2 });
		const reported: DeadLetter[] = [];
		const onLetter = (letter: DeadLetter) => void reported.push(letter);
		expect(await b.deadLetters(sendEmail).requeue({ limit: 1, onLetter })).toBe(1);
		expect(reported.map((letter) => [letter.reason, letter.error])).toEqual([
			['non-retryable', 'broken']
		]);
		await until(() => seen.length === 3);
		const requeued = seen[2]!.headers;
		expect(requeued['bk-requeued-from']).toBe(first.id);
		expect(requeued['ce-id']).not.toBe(first.id);
		expect(Object.keys(requeued).some((name) => name.startsWith('bk-dead-letter-'))).toBe(false);
		expect(await b.deadLetters(sendEmail).requeue()).toBe(1);
		await until(() => seen.length === 4);
		expect(await b.deadLetters(sendEmail).stats()).toMatchObject({ waiting: 0 });
		expect(await b.stats(sendEmail)).toMatchObject({ waiting: 0, inFlight: 0 });
	});

	test('requeue also moves letters that stats count as in flight or delayed', async () => {
		// As NATS reports letters a failed dead-letter handler already saw, and Redis its retries.
		const inner = memory();
		const keepGroupLease: Record<string, boolean | undefined> = {};
		const driver: Driver = {
			...inner,
			consume: (sub, signal) => {
				keepGroupLease[sub.group] = sub.keepGroupLease;
				return inner.consume(sub, signal);
			},
			stats: async (topic, group) => {
				const { waiting, inFlight = 0, delayed = 0 } = await inner.stats!(topic, group);
				return { waiting: 0, inFlight: waiting + inFlight - 1, delayed: delayed + 1 };
			}
		};
		const b = bus({ driver });
		let healthy = false;
		let failed = 0;
		const handled: string[] = [];
		b.work(
			sendEmail,
			({ to }) => {
				if (!healthy) {
					failed++;
					throw new NonRetryableError('broken');
				}
				handled.push(to);
			},
			quick
		);
		for (const to of ['a@example.com', 'b@example.com', 'c@example.com']) {
			await b.enqueue(sendEmail, { to });
		}
		await until(() => failed === 3);
		await sleep(20);
		healthy = true;
		expect(await b.deadLetters(sendEmail).requeue()).toBe(3);
		await until(() => handled.length === 3);
		// Only requeue's own reader leaves the group's lease alone.
		expect(keepGroupLease).toEqual({ [JOB_GROUP]: undefined, dlq: true });
	});

	test('a requeued event goes back to the failed group only', async () => {
		const b = bus();
		const handled: string[] = [];
		let billingFailures = 0;
		b.subscribe(orderPlaced, 'audit', () => void handled.push('audit'), quick);
		b.subscribe(
			orderPlaced,
			'billing',
			() => {
				if (billingFailures++ === 0) throw new NonRetryableError('broken');
				handled.push('billing');
			},
			quick
		);
		await b.publish(orderPlaced, { orderId: 'o-1' });
		await until(() => handled.length === 1 && billingFailures === 1);
		await sleep(20);
		expect(await b.deadLetters(orderPlaced, 'billing').requeue()).toBe(1);
		await until(() => handled.includes('billing'));
		await sleep(30);
		expect(handled.sort()).toEqual(['audit', 'billing']);
	});

	test('dead letters of an event need the subscriber group', () => {
		expect(() => bus().deadLetters(orderPlaced)).toThrow(/subscriber group/);
	});
});

describe('consumers', () => {
	test('concurrency limits the handlers running at once', async () => {
		const b = bus();
		let active = 0;
		let peak = 0;
		let done = 0;
		b.work(
			sendEmail,
			async () => {
				peak = Math.max(peak, ++active);
				await sleep(20);
				active--;
				done++;
			},
			{ concurrency: 2 }
		);
		for (let i = 0; i < 6; i++) await b.enqueue(sendEmail, { to: `${i}@example.com` });
		await until(() => done === 6);
		expect(peak).toBe(2);
	});

	test('close returns within shutdownTimeoutMs plus 5 s when the broker stops answering', async () => {
		const inner = memory();
		const never = new Promise<void>(() => {});
		// A silent connection: the ack and the driver's close never come back.
		const driver: Driver = {
			...inner,
			async *consume(sub, signal) {
				for await (const delivery of inner.consume(sub, signal)) {
					yield { ...delivery, ack: () => never };
				}
				await never;
			},
			close: () => {
				closes++;
				return never;
			}
		};
		let closes = 0;
		const b = bus({ driver, shutdownTimeoutMs: 100 });
		let handled = 0;
		b.work(sendEmail, () => void handled++);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => handled === 1);
		const started = Date.now();
		await b.close();
		expect(Date.now() - started).toBeGreaterThanOrEqual(5_000);
		expect(Date.now() - started).toBeLessThan(6_000);
		// The consumer never finished closing: the driver is closed all the same, once.
		expect(closes).toBe(1);
	}, 10_000);

	test('close waits for a running handler and releases deliveries that did not start', async () => {
		const server = createMemoryServer();
		const worker = bus({ driver: memory({ server }) });
		const producer = bus({ driver: memory({ server }) });
		let finish = () => {};
		const started: string[] = [];
		const finished: string[] = [];
		const consumer = worker.work(
			sendEmail,
			async (payload) => {
				started.push(payload.to);
				if (payload.to === 'a@example.com') await new Promise<void>((r) => (finish = r));
				finished.push(payload.to);
			},
			{ concurrency: 2 }
		);
		await producer.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => started.length === 1);
		const closing = consumer.close();
		await producer.enqueue(sendEmail, { to: 'b@example.com' });
		await sleep(30);
		expect(started).toEqual(['a@example.com']);
		finish();
		await closing;
		expect(finished).toEqual(['a@example.com']);

		const attempts: number[] = [];
		producer.work(sendEmail, (_, ctx) => void attempts.push(ctx.attempt));
		await until(() => attempts.length === 1);
		// b was taken once by the closing consumer and released.
		expect(attempts).toEqual([2]);
	});

	test('the shutdown timeout aborts a handler that does not finish', async () => {
		const server = createMemoryServer();
		const worker = bus({ driver: memory({ server }), shutdownTimeoutMs: 30 });
		let signal: AbortSignal | undefined;
		worker.work(sendEmail, (_, ctx) => {
			signal = ctx.signal;
			return new Promise<void>(() => {});
		});
		await worker.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => signal !== undefined);
		await worker.close();
		expect(signal!.aborted).toBe(true);

		const again = bus({ driver: memory({ server }) });
		const attempts: number[] = [];
		again.work(sendEmail, (_, ctx) => void attempts.push(ctx.attempt));
		await until(() => attempts.length === 1);
		expect(attempts).toEqual([2]);
	});

	test('leases are extended while a handler runs', async () => {
		const b = bus();
		let calls = 0;
		b.work(
			sendEmail,
			async () => {
				calls++;
				await sleep(150);
			},
			{ timeoutMs: 1000, leaseMs: 40, concurrency: 2 }
		);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await sleep(250);
		expect(calls).toBe(1);
	});

	test('an event reaches every subscribed group once', async () => {
		const b = bus();
		const got: string[] = [];
		const billing = b.subscribe(
			orderPlaced,
			'billing',
			(p) => void got.push(`billing:${p.orderId}`)
		);
		const mail = b.subscribe(orderPlaced, 'mail', (p) => void got.push(`mail:${p.orderId}`));
		await Promise.all([billing.ready, mail.ready]);
		await b.publish(orderPlaced, { orderId: 'o-1' });
		await until(() => got.length === 2);
		await sleep(30);
		expect(got.sort()).toEqual(['billing:o-1', 'mail:o-1']);
	});

	test('the dead-letter group name is reserved', async () => {
		const b = bus();
		expect(() => b.subscribe(orderPlaced, 'dlq', () => {})).toThrow(/reserved/);
		expect(() => b.deadLetters(orderPlaced, 'dlq')).toThrow(/reserved/);
		await expect(b.stats(orderPlaced, 'dlq')).rejects.toThrow(/reserved/);
	});

	test('a contract topic of 100 characters still has a readable dead-letter topic', async () => {
		const long = defineEvent({ type: 'e'.repeat(100), schema: z.object({}) });
		const b = bus();
		b.subscribe(long, 'g'.repeat(100), () => {
			throw new NonRetryableError('no');
		});
		const letters = deadLetters(b, long, 'g'.repeat(100));
		await b.publish(long, {});
		await until(() => letters.length === 1);
	});

	test('broken headers or a broken attempt from a driver dead-letter the message at once', async () => {
		const inner = memory();
		let broken = 0;
		const driver: Driver = {
			...inner,
			async *consume(sub, signal) {
				for await (const delivery of inner.consume(sub, signal)) {
					if (sub.group !== JOB_GROUP) yield delivery;
					else if (broken++ === 0) yield { ...delivery, headers: null as never };
					else yield { ...delivery, attempt: Number.NaN };
				}
			}
		};
		const b = bus({ driver, onError: () => {} });
		let handled = 0;
		b.work(sendEmail, () => void handled++, quick);
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await b.enqueue(sendEmail, { to: 'b@example.com' });
		await until(() => letters.length === 2);
		expect(handled).toBe(0);
		expect(letters.map((letter) => letter.reason)).toEqual(['invalid-message', 'invalid-message']);
		expect(broken).toBe(2);
	});
});

describe('sending', () => {
	test('delayMs and at hold a job back', async () => {
		const b = bus();
		const got: Array<[string, number]> = [];
		const start = Date.now();
		b.work(sendEmail, (p) => void got.push([p.to, Date.now() - start]));
		await b.enqueue(sendEmail, { to: 'delay@example.com' }, { delayMs: 120 });
		await b.enqueue(sendEmail, { to: 'at@example.com' }, { at: new Date(start + 60) });
		await until(() => got.length === 2);
		expect(got.map(([to]) => to)).toEqual(['at@example.com', 'delay@example.com']);
		expect(got[0]![1]).toBeGreaterThanOrEqual(55);
		expect(got[1]![1]).toBeGreaterThanOrEqual(115);
	});

	test('a second message with the same dedupKey is dropped', async () => {
		const b = bus();
		await b.enqueue(sendEmail, { to: 'a@example.com' }, { dedupKey: 'welcome:1' });
		await b.enqueue(sendEmail, { to: 'a@example.com' }, { dedupKey: 'welcome:1' });
		await b.enqueue(sendEmail, { to: 'a@example.com' }, { dedupKey: 'welcome:2' });
		expect((await b.stats(sendEmail)).waiting).toBe(2);
	});

	test('prepare builds a validated message without sending it and ensures the job group', async () => {
		const driver = memory();
		const b = bus({ driver });
		const message = await b.prepare(sendEmail, { to: 'a@example.com' }, { delayMs: 1000 });
		expect(message.topic).toBe('email.send');
		expect(message.headers['ce-id']).toBe(message.id);
		expect(message.notBefore).toBeGreaterThan(Date.now());
		expect(JSON.parse(decoder.decode(message.body))).toEqual({ to: 'a@example.com', retries: 0 });
		expect(await b.stats(sendEmail)).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
		// Published later, as the caller's transaction would: the group already exists.
		await driver.publish([{ ...message, notBefore: 0 }]);
		expect(await b.stats(sendEmail)).toEqual({ waiting: 1, inFlight: 0, delayed: 0 });
		await expect(b.prepare(sendEmail, { to: 'nope' })).rejects.toThrow(ValidationError);
	});

	test('a message from another language with plain CloudEvents headers is handled', async () => {
		const driver = memory();
		const b = bus({ driver });
		const got: Array<[unknown, HandlerContext]> = [];
		b.work(sendEmail, (payload, ctx) => void got.push([payload, ctx]));
		await driver.ensure({ topics: [{ name: 'email.send', groups: [JOB_GROUP] }] });
		// What a Python service writes: no broker-kit headers, no trace context.
		await driver.publish([
			{
				id: 'py-1',
				topic: 'email.send',
				headers: {
					'ce-specversion': '1.0',
					'ce-id': 'py-1',
					'ce-source': 'python-billing',
					'ce-type': 'email.send',
					'ce-time': '2026-11-13T10:00:00+00:00',
					'content-type': 'application/json; charset=utf-8'
				},
				body: encoder.encode(JSON.stringify({ to: 'py@example.com' }))
			}
		]);
		await until(() => got.length === 1);
		const [payload, ctx] = got[0]!;
		expect(payload).toEqual({ to: 'py@example.com', retries: 0 });
		expect(ctx.event).toMatchObject({ id: 'py-1', source: 'python-billing' });
		expect(ctx.event.time?.toISOString()).toBe('2026-11-13T10:00:00.000Z');
	});
});

describe('fail fast', () => {
	test('a delay longer than maxDelayMs', async () => {
		const b = bus({ driver: tight({ maxDelayMs: 1000 }) });
		await expect(b.enqueue(sendEmail, { to: 'a@example.com' }, { delayMs: 5000 })).rejects.toThrow(
			/maxDelayMs/
		);
		await expect(
			b.enqueue(sendEmail, { to: 'a@example.com' }, { at: Date.now() + 5000 })
		).rejects.toThrow(/maxDelayMs/);
	});

	test('a backoff that exceeds maxDelayMs', () => {
		const b = bus({ driver: tight({ maxDelayMs: 5000 }) });
		// Default backoff reaches 8 s before the 5th attempt.
		expect(() => b.work(sendEmail, () => {})).toThrow(/maxDelayMs/);
		expect(() => b.work(sendEmail, () => {}, { maxAttempts: 3 })).not.toThrow();
		expect(() => b.work(sendEmail, () => {}, { backoff: () => 10_000 })).toThrow(/maxDelayMs/);
	});

	test('a lease longer than the driver allows, or shorter than the timeout without extend', () => {
		const lease = { kind: 'timer', maxMs: 10_000, extend: false } as const;
		const b = bus({ driver: tight({ lease }) });
		expect(() => b.work(sendEmail, () => {}, { leaseMs: 20_000 })).toThrow(/lease\.maxMs/);
		expect(() => b.work(sendEmail, () => {}, { timeoutMs: 5000, leaseMs: 4000 })).toThrow(
			/cannot extend/
		);
		expect(() => b.work(sendEmail, () => {}, { timeoutMs: 5000, leaseMs: 9000 })).not.toThrow();
	});

	test('a connection lease without extend shorter than the timeout', () => {
		const lease = { kind: 'connection', maxMs: 3000, extend: false } as const;
		const b = bus({ driver: tight({ lease }) });
		expect(() => b.work(sendEmail, () => {}, { timeoutMs: 5000, leaseMs: 2000 })).toThrow(
			/timeoutMs \(5000\) must be shorter than .* lease\.maxMs \(3000\)/
		);
		// The default leaseMs (timeoutMs + 30 s) is capped at lease.maxMs instead of failing.
		expect(() => b.work(sendEmail, () => {}, { timeoutMs: 2000 })).not.toThrow();
	});

	test('the default lease is capped at lease.maxMs', () => {
		const lease = { kind: 'timer', maxMs: 60_000, extend: true } as const;
		const b = bus({ driver: tight({ lease }) });
		expect(() => b.work(sendEmail, () => {}, { timeoutMs: 50_000 })).not.toThrow();
	});

	test('a payload JSON cannot hold names the documented error and keeps the reason', async () => {
		const loose = defineJob({ name: 'loose', schema: z.any() });
		const b = bus({ driver: memory() });
		await expect(b.enqueue(loose, { n: 1n })).rejects.toThrow(
			/^The payload is not JSON-serializable: .*BigInt/
		);
	});

	test('a dedupKey on a driver without deduplication', async () => {
		const b = bus({ driver: tight({ dedup: null }) });
		await expect(b.enqueue(sendEmail, { to: 'a@example.com' }, { dedupKey: 'k' })).rejects.toThrow(
			/does not deduplicate/
		);
	});

	test('a message over maxMessageBytes, less the room kept for dead-letter headers', async () => {
		const b = bus({ driver: tight({ maxMessageBytes: 2048 + 300 }) });
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await expect(b.enqueue(sendEmail, { to: `${'a'.repeat(300)}@example.com` })).rejects.toThrow(
			/over 300/
		);
	});

	test('stats on a driver without stats', async () => {
		const { stats: _, ...withoutStats } = memory();
		const b = bus({ driver: withoutStats });
		await expect(b.stats(sendEmail)).rejects.toThrow(/does not report queue stats/);
	});

	test('a publish middleware that calls next twice sends nothing twice', async () => {
		const inner = memory();
		let published = 0;
		const driver: Driver = {
			...inner,
			publish: (messages) => ((published += messages.length), inner.publish(messages))
		};
		const twice: Middleware = {
			async publish(_ctx, next) {
				await next();
				await next();
			}
		};
		const b = bus({ driver, middleware: [twice] });
		await expect(b.enqueue(sendEmail, { to: 'a@example.com' })).rejects.toThrow(/more than once/);
		expect(published).toBe(1);
	});

	test('a header from middleware that a driver would refuse or change', async () => {
		const inner = memory();
		let published = 0;
		const driver: Driver = {
			...inner,
			publish: (messages) => ((published += messages.length), inner.publish(messages))
		};
		const cases: Array<[string, unknown, RegExp]> = [
			['X-Tenant', 'acme', /Invalid header name "X-Tenant"/],
			['x-tenant', 'acme\nevil', /Invalid value of header "x-tenant"/],
			['x-tenant', 'acme ', /Invalid value of header "x-tenant"/],
			['x-tenant', 42, /Invalid value of header "x-tenant"/]
		];
		for (const [name, value, error] of cases) {
			const header: Middleware = {
				async publish(ctx, next) {
					(ctx.headers as Record<string, unknown>)[name] = value;
					await next();
				}
			};
			const b = bus({ driver, middleware: [header] });
			await expect(b.enqueue(sendEmail, { to: 'a@example.com' })).rejects.toThrow(error);
		}
		expect(published).toBe(0);
	});

	test('a contract topic that ends in .dlq or is over 100 characters', () => {
		const schema = z.object({});
		expect(() => defineJob({ name: 'orders.billing.dlq', schema })).toThrow(/\.dlq/);
		expect(() => defineEvent({ type: 'e'.repeat(101), schema })).toThrow(/100 characters/);
	});

	test('bus options that cannot work', async () => {
		expect(() => bus({ source: '' })).toThrow(/source/);
		expect(() => bus({ source: 'mail\nservice' })).toThrow(/source/);
		expect(() => bus({ source: 'mail ' })).toThrow(/source/);
		expect(() => bus({ shutdownTimeoutMs: 2 ** 31 })).toThrow(RangeError);
		expect(() => bus({ shutdownTimeoutMs: Number.NaN })).toThrow(RangeError);
		expect(() => bus().work(sendEmail, () => {}, { timeoutMs: 2 ** 31 })).toThrow(RangeError);
		expect(() =>
			bus()
				.deadLetters(sendEmail)
				.consume(() => {}, { maxAttempts: 0 })
		).toThrow(RangeError);
		await expect(bus().deadLetters(sendEmail).requeue({ limit: -1 })).rejects.toThrow(RangeError);
	});

	test('a subject or dedupKey that a driver would refuse or change', async () => {
		const b = bus();
		const payload = { to: 'a@example.com' };
		for (const subject of ['', 'a\nb', ' a']) {
			await expect(b.enqueue(sendEmail, payload, { subject })).rejects.toThrow(/subject/);
		}
		for (const dedupKey of ['', 'k\r\n', 'k ']) {
			await expect(b.enqueue(sendEmail, payload, { dedupKey })).rejects.toThrow(/dedupKey/);
		}
	});

	test('a closed bus refuses work', async () => {
		const b = bus();
		await b.close();
		await expect(b.enqueue(sendEmail, { to: 'a@example.com' })).rejects.toThrow(/closed/);
		expect(() => b.work(sendEmail, () => {})).toThrow(/closed/);
	});
});

describe('dead-letter consumer', () => {
	test('reads the dead-letter topic of a subscriber group', async () => {
		const b = bus();
		const subscribers = [
			b.subscribe(
				orderPlaced,
				'billing',
				() => {
					throw new NonRetryableError('no such order');
				},
				quick
			),
			b.subscribe(orderPlaced, 'mail', () => {})
		];
		const billing = deadLetters(b, orderPlaced, 'billing');
		const mail = deadLetters(b, orderPlaced, 'mail');
		await Promise.all(subscribers.map((s) => s.ready));
		await b.publish(orderPlaced, { orderId: 'o-2' });
		await until(() => billing.length === 1);
		await sleep(30);
		expect(mail).toEqual([]);
		expect(billing[0]).toMatchObject({ group: 'billing', reason: 'non-retryable' });
		expect(deadLetterTopic('order.placed', 'billing')).toBe('order.placed.billing.dlq');
	});

	test('a failing dead-letter handler is retried', async () => {
		const b = bus();
		b.work(
			sendEmail,
			() => {
				throw new NonRetryableError('x');
			},
			quick
		);
		const attempts: number[] = [];
		b.deadLetters(sendEmail).consume((_, ctx) => {
			attempts.push(ctx.attempt);
			if (ctx.attempt < 3) throw new Error('still failing');
		}, quick);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => attempts.length === 3);
		await sleep(30);
		expect(attempts).toEqual([1, 2, 3]);
	});
});

describe('middleware', () => {
	test('runs in onion order, first is outermost, and may add headers', async () => {
		const log: string[] = [];
		const named = (name: string): Middleware => ({
			async publish(ctx, next) {
				log.push(`${name}:publish:before`);
				ctx.headers[`x-${name}`] = name;
				await next();
				log.push(`${name}:publish:after`);
			},
			async consume(ctx, next) {
				log.push(`${name}:consume:before:${ctx.attempt}:${ctx.group}`);
				await next();
				log.push(`${name}:consume:after`);
			}
		});
		const b = bus({ middleware: [named('a'), named('b')] });
		let headers: Record<string, string> = {};
		b.work(sendEmail, (_, ctx) => {
			log.push('handler');
			headers = ctx.headers;
		});
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => log.length === 9);
		expect(log).toEqual([
			'a:publish:before',
			'b:publish:before',
			'b:publish:after',
			'a:publish:after',
			'a:consume:before:1:default',
			'b:consume:before:1:default',
			'handler',
			'b:consume:after',
			'a:consume:after'
		]);
		expect(headers).toMatchObject({ 'x-a': 'a', 'x-b': 'b' });
	});

	test('a consume middleware that throws counts as a handler failure', async () => {
		const b = bus({
			middleware: [
				{
					async consume() {
						throw new NonRetryableError('rejected by middleware');
					}
				}
			]
		});
		const calls: unknown[] = [];
		b.work(sendEmail, (p) => void calls.push(p), quick);
		const letters = deadLetters(b, sendEmail);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => letters.length === 1);
		expect(calls).toEqual([]);
		expect(letters[0]!.reason).toBe('non-retryable');
	});
});

describe('connection errors', () => {
	/** The worker's first delivery stream breaks right after its first delivery. */
	function flaky(mode: 'throw' | 'end'): Driver {
		const inner = memory();
		let calls = 0;
		return {
			...inner,
			async *consume(sub, signal) {
				const breaks = sub.group === JOB_GROUP && ++calls === 1;
				for await (const delivery of inner.consume(sub, signal)) {
					yield delivery;
					if (!breaks) continue;
					if (mode === 'throw') throw new Error('connection reset');
					return;
				}
			}
		};
	}

	for (const mode of ['throw', 'end'] as const) {
		test(`the consumer reconnects when the delivery stream ${mode === 'throw' ? 'throws' : 'ends'}`, async () => {
			const errors: Array<[unknown, ConsumerErrorContext]> = [];
			const b = bus({
				driver: flaky(mode),
				onError: (error, ctx) => void errors.push([error, ctx])
			});
			let active = 0;
			let peak = 0;
			const handled: string[] = [];
			const worker = b.work(
				sendEmail,
				async (payload) => {
					peak = Math.max(peak, ++active);
					// a outlives its broken stream: its delivery must stay valid and keep its slot.
					await sleep(payload.to === 'a@example.com' ? 200 : 40);
					active--;
					handled.push(payload.to);
				},
				{ concurrency: 2 }
			);
			await worker.ready;
			await b.enqueue(sendEmail, { to: 'a@example.com' });
			await until(() => errors.length === 1);
			for (const to of ['b', 'c', 'd']) await b.enqueue(sendEmail, { to: `${to}@example.com` });
			await until(() => handled.length === 4);
			expect(handled.sort()).toEqual(['a', 'b', 'c', 'd'].map((to) => `${to}@example.com`));
			// Two slots in total, although the new stream also allows two.
			expect(peak).toBe(2);
			const [error, ctx] = errors[0]!;
			expect((error as Error).message).toMatch(mode === 'throw' ? /connection reset/ : /ended/);
			expect(ctx).toEqual({ topic: 'email.send', group: JOB_GROUP, phase: 'consume' });
			expect(await b.stats(sendEmail)).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
			await worker.close();
			expect(await worker.done).toBeUndefined();
		});
	}

	test('after the broker lost its topology, a failed send and a reconnecting consumer declare it again', async () => {
		const inner = memory();
		let ensures = 0;
		// What the broker lost: the topic (publish fails) or the group (the delivery stream breaks).
		let lostTopic = false;
		let lostGroup = false;
		const driver: Driver = {
			...inner,
			async ensure(topology) {
				ensures++;
				lostTopic = lostGroup = false;
				await inner.ensure(topology);
			},
			async publish(messages) {
				if (lostTopic) throw new Error('topic does not exist');
				await inner.publish(messages);
			},
			async *consume(sub, signal) {
				for await (const delivery of inner.consume(sub, signal)) {
					yield delivery;
					if (lostGroup) throw new Error('NOGROUP');
				}
			}
		};
		const errors: unknown[] = [];
		const b = bus({ driver, onError: (error) => void errors.push(error) });
		const handled: string[] = [];
		const worker = b.work(sendEmail, (p) => void handled.push(p.to));
		await worker.ready;
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => handled.length === 1);
		const before = ensures;

		lostTopic = true;
		await expect(b.enqueue(sendEmail, { to: 'x@example.com' })).rejects.toThrow(/does not exist/);
		await b.enqueue(sendEmail, { to: 'b@example.com' });
		expect(ensures).toBe(before + 1);
		await until(() => handled.length === 2);

		lostGroup = true;
		await b.enqueue(sendEmail, { to: 'c@example.com' });
		await until(() => errors.length === 1);
		await b.enqueue(sendEmail, { to: 'd@example.com' });
		await until(() => handled.length === 4);
		expect(String(errors[0])).toMatch(/NOGROUP/);
		expect(ensures).toBe(before + 2);
		await worker.close();
	});

	test("stats declares a job's group first, an event's group never", async () => {
		const inner = memory();
		const ensured: string[] = [];
		const driver: Driver = {
			...inner,
			async ensure(topology) {
				for (const t of topology.topics) ensured.push(`${t.name}/${t.groups.join()}`);
				await inner.ensure(topology);
			}
		};
		const b = bus({ driver });
		const placed = defineEvent({ type: 'order.placed', schema: z.object({}) });
		expect(await b.stats(sendEmail)).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
		await b.stats(placed, 'billing');
		await b.deadLetters(sendEmail).stats();
		expect(ensured).toEqual([`email.send/${JOB_GROUP}`]);
	});

	test('a throwing ack is reported and the message is redelivered', async () => {
		const inner = memory();
		let failed = false;
		const driver: Driver = {
			...inner,
			async *consume(sub, signal) {
				for await (const delivery of inner.consume(sub, signal)) {
					yield failed
						? delivery
						: {
								...delivery,
								ack: async () => {
									failed = true;
									throw new Error('ack lost');
								}
							};
				}
			}
		};
		const errors: ConsumerErrorContext[] = [];
		const b = bus({ driver, onError: (_, ctx) => void errors.push(ctx) });
		const attempts: number[] = [];
		b.work(sendEmail, (_, ctx) => void attempts.push(ctx.attempt));
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => attempts.length === 2);
		expect(attempts).toEqual([1, 2]);
		expect(errors).toEqual([{ topic: 'email.send', group: JOB_GROUP, phase: 'settle' }]);
		await sleep(20);
		expect(await b.stats(sendEmail)).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
	});

	test('a consumer closed from onError stops without one more reconnect pause', async () => {
		const inner = memory();
		const driver: Driver = {
			...inner,
			async *consume() {
				throw new Error('broker down');
			}
		};
		let failures = 0;
		let closedAt = 0;
		const b = bus({
			driver,
			onError: () => {
				// By the sixth failure the pause has grown to 3.2 s.
				if (++failures === 6) {
					closedAt = Date.now();
					void worker.close();
				}
			}
		});
		const worker = b.work(sendEmail, () => {});
		await worker.done;
		expect(failures).toBe(6);
		expect(Date.now() - closedAt).toBeLessThan(1000);
	}, 10_000);

	test('done rejects only when onError itself throws', async () => {
		const b = bus({
			driver: flaky('throw'),
			onError: () => {
				throw new Error('give up');
			}
		});
		const worker = b.work(sendEmail, () => {});
		await worker.ready;
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await expect(worker.done).rejects.toThrow('give up');
	});
});

describe('invalid options', () => {
	test('consumer options that are not positive numbers', () => {
		const b = bus();
		for (const concurrency of [0, 1.5, Number.NaN]) {
			expect(() => b.work(sendEmail, () => {}, { concurrency })).toThrow(
				/concurrency must be an integer >= 1/
			);
		}
		expect(() => b.work(sendEmail, () => {}, { maxAttempts: 0 })).toThrow(/maxAttempts/);
		for (const timeoutMs of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
			expect(() => b.work(sendEmail, () => {}, { timeoutMs })).toThrow(
				/timeoutMs must be a number of ms above 0/
			);
		}
		expect(() => b.work(sendEmail, () => {}, { leaseMs: 0 })).toThrow(/leaseMs must be/);
	});

	test('delayMs together with at, or a bad delayMs', async () => {
		const b = bus();
		const payload = { to: 'a@example.com' };
		await expect(
			b.enqueue(sendEmail, payload, { delayMs: 10, at: Date.now() + 10 })
		).rejects.toThrow(/either delayMs or at/);
		for (const delayMs of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
			await expect(b.enqueue(sendEmail, payload, { delayMs })).rejects.toThrow(
				/delayMs must be a finite number >= 0/
			);
		}
	});
});

describe('failures inside the consumer', () => {
	/** The first delivery's settle calls (and `release`) throw. */
	function brokenSettle(): Driver {
		const inner = memory();
		return {
			...inner,
			async *consume(sub, signal) {
				for await (const delivery of inner.consume(sub, signal)) {
					const lost = async () => {
						throw new Error('connection lost');
					};
					yield { ...delivery, ack: lost, release: lost };
				}
			}
		};
	}

	test('a release that fails after a failed settle is reported too', async () => {
		const errors: Array<[unknown, ConsumerErrorContext]> = [];
		const b = bus({ driver: brokenSettle(), onError: (e, ctx) => void errors.push([e, ctx]) });
		b.work(sendEmail, () => {});
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => errors.length >= 2);
		expect(errors.slice(0, 2).map(([, ctx]) => ctx.phase)).toEqual(['settle', 'settle']);
		expect((errors[0]![0] as Error).message).toBe('connection lost');
	});

	test('a backoff that turns invalid at retry time is reported and the delivery is released', async () => {
		let calls = 0;
		const errors: Array<[unknown, ConsumerErrorContext]> = [];
		const b = bus({ onError: (e, ctx) => void errors.push([e, ctx]) });
		const attempts: number[] = [];
		b.work(
			sendEmail,
			(_, ctx) => {
				attempts.push(ctx.attempt);
				if (ctx.attempt === 1) throw new Error('boom');
			},
			// The probe at startup passes; the call made when the first attempt fails does not.
			{ backoff: () => (++calls > 4 ? Number.NaN : 5) }
		);
		await b.enqueue(sendEmail, { to: 'a@example.com' });
		await until(() => attempts.length === 2);
		expect(errors).toHaveLength(1);
		expect(errors[0]![1].phase).toBe('process');
		expect((errors[0]![0] as Error).message).toMatch(/finite delay >= 0/);
	});

	test('without onError the error goes to console.error with its phase and place', async () => {
		const log = spyOn(console, 'error').mockImplementation(() => {});
		try {
			const b = bus({ driver: brokenSettle() });
			b.work(sendEmail, () => {});
			await b.enqueue(sendEmail, { to: 'a@example.com' });
			await until(() => log.mock.calls.length >= 1);
			expect(String(log.mock.calls[0]![0])).toMatch(/settle error in email\.send/);
		} finally {
			log.mockRestore();
		}
	});
});

test('a driver that cannot extend leases still delivers and settles', async () => {
	const lease = { kind: 'timer', maxMs: 60_000, extend: false } as const;
	const b = bus({ driver: tight({ lease }) });
	const seen: string[] = [];
	b.work(sendEmail, (payload) => void seen.push(payload.to), { timeoutMs: 1000, leaseMs: 5000 });
	await b.enqueue(sendEmail, { to: 'a@example.com' });
	await until(() => seen.length === 1);
	await sleep(20);
	expect(await b.stats(sendEmail)).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
});
