import { randomUUID } from 'node:crypto';

import { sleep } from 'bun';
import { afterAll, beforeAll, expect, test } from 'bun:test';

import type { Driver, OutboundMessage, Subscription } from '../../driver.ts';
import type { PgPool } from './index.ts';

import { conformanceScenarios } from '../../conformance/index.ts';
import { Pool } from 'pg';
import { z } from 'zod';

import { createBus, defineEvent, defineJob } from '../../index.ts';
import { decode } from '../../message.ts';
import { postgres, publishIn } from './index.ts';

const { DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit' } = process.env;

// A schema of its own per test file run, so concurrent runs never meet.
const schema = `bk_test_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
const admin = new Pool({ connectionString: DATABASE_URL, max: 2 });

/** Pools created by a test; ended with the driver, or in afterAll for the ones left over. */
const pools = new Set<Pool>();
const endPool = async (pool: Pool) => {
	if (pools.delete(pool)) await pool.end();
};

type DriverOptions = Partial<Parameters<typeof postgres>[0]>;

/** A driver on its own pool; closing the driver also ends that pool, like a process exiting. */
function createDriver(options: DriverOptions = {}): Driver {
	const pool = new Pool({ connectionString: DATABASE_URL, max: 4, idleTimeoutMillis: 500 });
	pools.add(pool);
	const driver = postgres({ pool, schema, pollIntervalMs: 200, ...options });
	return {
		...driver,
		close: async () => {
			await driver.close();
			await endPool(pool);
		}
	};
}

afterAll(async () => {
	await Promise.all([...pools].map(endPool));
	await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
	await admin.end();
});

for (const s of await conformanceScenarios({ createDriver: () => createDriver(), leaseMs: 500 })) {
	(s.skip ? test.skip : test)(s.name, s.run, 30_000);
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const message = (topic: string, extra: Partial<OutboundMessage> = {}): OutboundMessage => {
	const id = randomUUID();
	return {
		id,
		topic,
		headers: { 'ce-id': id },
		body: encoder.encode(`body ${id}`),
		...extra
	};
};
const unique = () => randomUUID().replaceAll('-', '').slice(0, 10);

/** Reads one delivery of a group, or undefined after `ms`. */
async function readOne(driver: Driver, topic: string, group: string, ms: number) {
	const controller = new AbortController();
	try {
		const iterator = driver
			.consume(
				{ topic, group, maxInFlight: 10, leaseMs: 5000, deadLetterTopic: `${topic}.${group}.dlq` },
				controller.signal
			)
			[Symbol.asyncIterator]();
		const result = await Promise.race([iterator.next(), sleep(ms).then(() => undefined)]);
		return result && !result.done ? result.value : undefined;
	} finally {
		controller.abort();
	}
}

test('publishIn: a rolled-back transaction delivers nothing, a committed one delivers', async () => {
	const driver = createDriver();
	const [topic, group] = [`outbox.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const pool = new Pool({ connectionString: DATABASE_URL, max: 2 });
		pools.add(pool);
		const rolledBack = message(topic);
		const committed = message(topic);

		const tx1 = await pool.connect();
		await tx1.query('BEGIN');
		await publishIn(tx1, [rolledBack], { schema });
		await tx1.query('ROLLBACK');
		tx1.release();

		const tx2 = await pool.connect();
		await tx2.query('BEGIN');
		await publishIn(tx2, [committed], { schema });
		// Not visible before commit, even to a consumer that is already polling.
		expect(await readOne(driver, topic, group, 400)).toBeUndefined();
		await tx2.query('COMMIT');
		tx2.release();

		const got = await readOne(driver, topic, group, 3000);
		expect(got?.id).toBe(committed.id);
		expect(decoder.decode(got?.body)).toBe(decoder.decode(committed.body));
		await endPool(pool);
	} finally {
		await driver.close();
	}
});

test('ensure from two pools at the same time creates the schema once and does not fail', async () => {
	const fresh = `${schema}_ensure`;
	const [a, b] = [createDriver({ schema: fresh }), createDriver({ schema: fresh })];
	try {
		const topology = { topics: [{ name: `t.${unique()}`, groups: ['g1', 'g2'] }] };
		await Promise.all([
			a.ensure(topology),
			b.ensure(topology),
			a.ensure(topology),
			b.ensure(topology)
		]);
		const { rows } = await admin.query(
			`SELECT count(*)::int AS n FROM "${fresh}".groups WHERE topic = $1 OR topic LIKE $2`,
			[topology.topics[0]!.name, `${topology.topics[0]!.name}.%`]
		);
		// 2 groups + 2 dead-letter topics with the dlq group
		expect(rows[0]!.n).toBe(4);
	} finally {
		await Promise.all([a.close(), b.close()]);
		await admin.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
	}
});

test('a schema dropped under a running driver comes back with the next ensure', async () => {
	const fresh = `${schema}_gone`;
	const driver = createDriver({ schema: fresh });
	const topic = `t.${unique()}`;
	const topology = { topics: [{ name: topic, groups: ['g'] }] };
	const sub = {
		topic,
		group: 'g',
		maxInFlight: 10,
		leaseMs: 5000,
		deadLetterTopic: `${topic}.g.dlq`
	};
	try {
		await driver.ensure(topology);
		const controller = new AbortController();
		const consuming = driver.consume(sub, controller.signal)[Symbol.asyncIterator]().next();
		await sleep(100);
		await admin.query(`DROP SCHEMA "${fresh}" CASCADE`);
		// The consumer ends with the error, so that the bus reconnects and runs ensure again.
		await expect(consuming).rejects.toThrow('does not exist');
		controller.abort();
		await expect(driver.publish([message(topic)])).rejects.toThrow('does not exist');
		await driver.ensure(topology);
		await driver.publish([message(topic)]);
		expect(await readOne(driver, topic, 'g', 2000)).toBeDefined();
	} finally {
		await driver.close();
		await admin.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
	}
});

test('settling a delivery never touches another message that got the same row number', async () => {
	// What a promoted replica that missed the last commits does, and a database restored empty.
	const fresh = `${schema}_reuse`;
	const [a, b] = [createDriver({ schema: fresh }), createDriver({ schema: fresh })];
	const [topic, group] = [`t.${unique()}`, 'g1'];
	const topology = { topics: [{ name: topic, groups: [group] }] };
	const sub: Subscription = {
		topic,
		group,
		maxInFlight: 10,
		leaseMs: 30_000,
		deadLetterTopic: `${topic}.${group}.dlq`
	};
	const controllers = [new AbortController(), new AbortController()];
	const hold = async (driver: Driver, count: number, signal: AbortSignal) => {
		const iterator = driver.consume(sub, signal)[Symbol.asyncIterator]();
		const held = [];
		while (held.length < count) held.push((await iterator.next()).value!);
		return held;
	};
	const rows = async () =>
		(
			await admin.query(
				`SELECT seq::int, topic, id, attempt, visible_at::text, claimed FROM "${fresh}".messages ORDER BY seq`
			)
		).rows;
	try {
		await a.ensure(topology);
		await a.publish(Array.from({ length: 6 }, () => message(topic)));
		const stale = await hold(a, 6, controllers[0]!.signal);

		await admin.query(`DROP SCHEMA "${fresh}" CASCADE`);
		await b.ensure(topology);
		await b.publish(Array.from({ length: 6 }, () => message(topic)));
		await hold(b, 6, controllers[1]!.signal);
		const before = await rows();
		expect(before.map((row) => [row.seq, row.attempt])).toEqual(
			[1, 2, 3, 4, 5, 6].map((seq) => [seq, 1])
		);

		const [ack, retry, release, dead, extend] = stale;
		await ack!.ack();
		await retry!.retry(0);
		await release!.release();
		await dead!.deadLetter({ 'bk-dead-letter-reason': 'max-attempts' });
		await extend!.extend!();
		// The abort releases what is still held: the extended one and the sixth.
		controllers[0]!.abort();
		await a.close();
		expect(await rows()).toEqual(before);
	} finally {
		for (const controller of controllers) controller.abort();
		await Promise.all([a.close(), b.close()]);
		await admin.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
	}
});

test('a connection lost inside a transaction of the driver rejects the call and nothing else', async () => {
	const fresh = `${schema}_lost`;
	const app = `bk_lost_${unique()}`;
	const pool = new Pool({ connectionString: DATABASE_URL, max: 2, application_name: app });
	pool.on('error', () => {});
	pools.add(pool);
	const driver = postgres({ pool, schema: fresh, notify: false, onError: () => {} });
	const topic = `t.${unique()}`;
	const topology = { topics: [{ name: topic, groups: ['g1'] }] };
	const uncaught: unknown[] = [];
	const onUncaught = (error: unknown) => uncaught.push(error);
	process.on('uncaughtException', onUncaught);
	/** Runs `call` against a lock, so it waits in its transaction, and kills its connection there. */
	const cutOff = async (lock: string, call: () => Promise<void>) => {
		const blocker = await admin.connect();
		try {
			await blocker.query('BEGIN');
			await blocker.query(lock);
			const outcome = call().then(
				() => 'resolved',
				() => 'rejected'
			);
			let killed = 0;
			while (!killed) {
				await sleep(20);
				const { rows } = await admin.query(
					`SELECT pg_terminate_backend(pid) FROM pg_stat_activity
					WHERE application_name = $1 AND wait_event_type = 'Lock'`,
					[app]
				);
				killed = rows.length;
			}
			expect(await outcome).toBe('rejected');
			await sleep(50);
		} finally {
			await blocker.query('ROLLBACK');
			blocker.release();
		}
	};
	try {
		await cutOff(`SELECT pg_advisory_xact_lock(hashtextextended('broker-kit:${fresh}', 0))`, () =>
			driver.ensure(topology)
		);
		await driver.ensure(topology);
		const big = () => message(topic, { body: new Uint8Array(20 * 1024 * 1024) });
		await cutOff(`LOCK "${fresh}".messages`, () => driver.publish([big(), big()]));
		expect(uncaught).toEqual([]);
		await driver.publish([message(topic)]);
		expect((await driver.stats!(topic, 'g1')).waiting).toBe(1);
	} finally {
		process.off('uncaughtException', onUncaught);
		await driver.close();
		await endPool(pool);
		await admin.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
	}
}, 30_000);

test('NOTIFY wakes an idle consumer long before the poll interval; polling-only mode waits for it', async () => {
	const topic = `wake.${unique()}`;
	const timeToDelivery = async (notify: boolean, pollIntervalMs: number) => {
		const consumer = createDriver({ notify, pollIntervalMs });
		const publisher = createDriver({ notify });
		const controller = new AbortController();
		try {
			const group = `g-${unique()}`;
			await consumer.ensure({ topics: [{ name: topic, groups: [group] }] });
			const iterator = consumer
				.consume(
					{ topic, group, maxInFlight: 1, leaseMs: 5000, deadLetterTopic: `${topic}.${group}.dlq` },
					controller.signal
				)
				[Symbol.asyncIterator]();
			const next = iterator.next();
			await sleep(300); // the consumer is idle now, parked on its poll timer
			const sentAt = Date.now();
			await publisher.publish([message(topic)]);
			const result = await Promise.race([next, sleep(5000).then(() => undefined)]);
			expect(result && !result.done).toBe(true);
			return Date.now() - sentAt;
		} finally {
			controller.abort();
			await Promise.all([consumer.close(), publisher.close()]);
		}
	};
	expect(await timeToDelivery(true, 30_000)).toBeLessThan(1000);
	expect(await timeToDelivery(false, 1500)).toBeGreaterThan(500);
});

test('a batch with repeated dedupKeys keeps the first message of each key, one row per group', async () => {
	const driver = createDriver();
	const [topic, group] = [`dedup.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const [a, b, c] = [
			message(topic, { dedupKey: 'k' }),
			message(topic, { dedupKey: 'k' }),
			message(topic)
		];
		await driver.publish([a, b, c]);
		expect((await driver.stats!(topic, group)).waiting).toBe(2);
		const { rows } = await admin.query(
			`SELECT id FROM "${schema}".messages WHERE topic = $1 AND grp = $2`,
			[topic, group]
		);
		expect(rows.map((r) => r.id).sort()).toEqual([a.id, c.id].sort());
	} finally {
		await driver.close();
	}
});

test('a message above maxMessageBytes is rejected and nothing is stored', async () => {
	const driver = createDriver();
	const [topic, group] = [`big.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const tooBig = message(topic, {
			body: new Uint8Array(driver.capabilities.maxMessageBytes + 1)
		});
		await expect(driver.publish([message(topic), tooBig])).rejects.toThrow(RangeError);
		expect((await driver.stats!(topic, group)).waiting).toBe(0);
	} finally {
		await driver.close();
	}
});

test('close does not end the pool it was given', async () => {
	const pool = new Pool({ connectionString: DATABASE_URL, max: 2 });
	pools.add(pool);
	const driver = postgres({ pool, schema, pollIntervalMs: 100 });
	const [topic, group] = [`pool.${unique()}`, `g-${unique()}`];
	await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
	const controller = new AbortController();
	const iterator = driver
		.consume(
			{ topic, group, maxInFlight: 1, leaseMs: 1000, deadLetterTopic: 'x' },
			controller.signal
		)
		[Symbol.asyncIterator]();
	const next = iterator.next();
	await sleep(150);
	await driver.close();
	expect((await next).done).toBe(true);
	expect((await pool.query('SELECT 1 AS one')).rows[0]!.one).toBe(1);
	await endPool(pool);
});

// --- the SQL functions other languages publish with ---------------------------------------------

/** Calls `<schema>.<fn>(...)` with named arguments, the way the docs show it; returns the id. */
async function callSql(fn: 'publish' | 'enqueue', args: Record<string, unknown>): Promise<string> {
	const names = Object.keys(args);
	const { rows } = await admin.query(
		`SELECT "${schema}".${fn}(${names.map((n, i) => `${n} => $${i + 1}`).join(', ')}) AS id`,
		Object.values(args)
	);
	return rows[0]!.id as string;
}

test('SQL publish: the driver delivers the message with the envelope the core builds', async () => {
	const driver = createDriver();
	const [topic, group] = [`sql.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const before = Date.now();
		const id = await callSql('publish', {
			type: topic,
			data: JSON.stringify({ orderId: 'o-1', total: 9.5 }),
			source: 'billing',
			subject: 'o-1',
			headers: JSON.stringify({
				traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'
			})
		});
		const got = await readOne(driver, topic, group, 3000);
		expect(got?.id).toBe(id);
		// A UUIDv7 whose timestamp is the publish time.
		expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
		const stamped = parseInt(id.replaceAll('-', '').slice(0, 12), 16);
		expect(stamped).toBeGreaterThanOrEqual(before - 1000);
		expect(stamped).toBeLessThanOrEqual(Date.now() + 1000);
		expect(got?.headers).toEqual({
			'ce-specversion': '1.0',
			'ce-id': id,
			'ce-source': 'billing',
			'ce-type': topic,
			'ce-time': new Date(stamped).toISOString(),
			'ce-subject': 'o-1',
			'content-type': 'application/json',
			traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'
		});
		expect(decode(got!.headers, got!.body).data).toEqual({ orderId: 'o-1', total: 9.5 });
	} finally {
		await driver.close();
	}
});

test('SQL enqueue and publish reach bus.work and bus.subscribe through schema validation', async () => {
	const job = defineJob({
		name: `sql.job.${unique()}`,
		schema: z.object({ to: z.email(), retries: z.number().default(0) })
	});
	const event = defineEvent({
		type: `sql.event.${unique()}`,
		schema: z.object({ id: z.string() })
	});
	// The job is enqueued before any worker exists: enqueue declares the default group, as bus.enqueue does.
	const jobId = await callSql('enqueue', {
		type: job.name,
		data: JSON.stringify({ to: 'ada@example.com' }),
		source: 'python-billing',
		id: 'job-1'
	});
	expect(jobId).toBe('job-1');

	const bus = createBus({ driver: createDriver(), source: 'ts' });
	try {
		const jobs: unknown[] = [];
		const events: Array<{
			group: string;
			payload: unknown;
			source: string;
			subject: string | undefined;
		}> = [];
		const worker = bus.work(job, (payload, ctx) => {
			jobs.push({ payload, id: ctx.id, source: ctx.event.source, type: ctx.event.type });
		});
		const subscribers = ['billing', 'mail'].map((group) =>
			bus.subscribe(event, group, (payload, ctx) => {
				events.push({ group, payload, source: ctx.event.source, subject: ctx.event.subject });
			})
		);
		await Promise.all([worker.ready, ...subscribers.map((s) => s.ready)]);
		await callSql('publish', {
			type: event.type,
			data: JSON.stringify({ id: 'e-1' }),
			source: 'python-billing',
			subject: 'e-1'
		});
		const deadline = Date.now() + 5000;
		while ((jobs.length < 1 || events.length < 2) && Date.now() < deadline) await sleep(20);
		expect(jobs).toEqual([
			{
				payload: { to: 'ada@example.com', retries: 0 },
				id: 'job-1',
				source: 'python-billing',
				type: job.name
			}
		]);
		expect(events.sort((a, b) => a.group.localeCompare(b.group))).toEqual([
			{ group: 'billing', payload: { id: 'e-1' }, source: 'python-billing', subject: 'e-1' },
			{ group: 'mail', payload: { id: 'e-1' }, source: 'python-billing', subject: 'e-1' }
		]);
	} finally {
		await bus.close();
	}
});

test('SQL publish: the same header names and formats as bus.prepare', async () => {
	const driver = createDriver();
	const job = defineJob({ name: `sql.parity.${unique()}`, schema: z.object({ n: z.number() }) });
	const bus = createBus({ driver, source: 'ts' });
	try {
		const prepared = await bus.prepare(job, { n: 1 }, { subject: 's' });
		await callSql('enqueue', { type: job.name, data: '{"n": 1}', source: 'ts', subject: 's' });
		const got = await readOne(driver, job.topic, 'default', 3000);
		expect(Object.keys(got!.headers).sort()).toEqual(Object.keys(prepared!.headers).sort());
		for (const name of ['ce-specversion', 'ce-source', 'ce-type', 'ce-subject', 'content-type']) {
			expect(got!.headers[name]).toBe(prepared!.headers[name]!);
		}
		expect(got!.headers['ce-time']).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/);
		expect(prepared!.headers['ce-time']).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/);
	} finally {
		await bus.close();
	}
});

test('SQL publish: fan-out, group_name, dedup_key and run_at behave like driver.publish', async () => {
	const driver = createDriver();
	const topic = `sql.sem.${unique()}`;
	const [a, b] = [`a-${unique()}`, `b-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [a, b] }] });
		const waiting = async () => [
			(await driver.stats!(topic, a)).waiting,
			(await driver.stats!(topic, b)).waiting
		];

		await callSql('publish', { type: topic, data: '1', source: 's' });
		expect(await waiting()).toEqual([1, 1]);

		await callSql('publish', { type: topic, data: '2', source: 's', group_name: a });
		expect(await waiting()).toEqual([2, 1]);
		// A group that does not exist gets nothing, as with OutboundMessage.group.
		await callSql('publish', { type: topic, data: '3', source: 's', group_name: 'nobody' });
		expect(await waiting()).toEqual([2, 1]);

		const first = await callSql('publish', { type: topic, data: '4', source: 's', dedup_key: 'k' });
		const second = await callSql('publish', {
			type: topic,
			data: '5',
			source: 's',
			dedup_key: 'k'
		});
		expect(second).not.toBe(first); // the duplicate still gets an id, like bus.enqueue
		expect(await waiting()).toEqual([3, 2]);
		// The key is shared with driver.publish: one dedup table.
		await driver.publish([message(topic, { dedupKey: 'k' })]);
		expect(await waiting()).toEqual([3, 2]);
		// A window that has passed lets the key through again.
		await callSql('publish', {
			type: topic,
			data: '6',
			source: 's',
			dedup_key: 'short',
			dedup_window: '10 milliseconds'
		});
		await sleep(30);
		await callSql('publish', { type: topic, data: '7', source: 's', dedup_key: 'short' });
		expect(await waiting()).toEqual([5, 4]);

		await callSql('publish', {
			type: topic,
			data: '8',
			source: 's',
			group_name: b,
			run_at: new Date(Date.now() + 60_000)
		});
		expect(await driver.stats!(topic, b)).toEqual({ waiting: 4, inFlight: 0, delayed: 1 });
	} finally {
		await driver.close();
	}
});

test('SQL publish: NOTIFY wakes an idle consumer', async () => {
	const driver = createDriver({ pollIntervalMs: 30_000 });
	const [topic, group] = [`sql.wake.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const next = driver
			.consume(
				{ topic, group, maxInFlight: 1, leaseMs: 5000, deadLetterTopic: `${topic}.${group}.dlq` },
				controller.signal
			)
			[Symbol.asyncIterator]()
			.next();
		await sleep(300);
		const sentAt = Date.now();
		await callSql('publish', { type: topic, data: '{}', source: 's' });
		const result = await Promise.race([next, sleep(5000).then(() => undefined)]);
		expect(result && !result.done).toBe(true);
		expect(Date.now() - sentAt).toBeLessThan(1000);
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('SQL publish and enqueue reject invalid input with a clear error and store nothing', async () => {
	const driver = createDriver();
	const [topic, group] = [`sql.bad.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const ok = { type: topic, data: '{}', source: 's' };
		const cases: Array<[Record<string, unknown>, RegExp]> = [
			[{ ...ok, type: 'Bad Name' }, /invalid type "Bad Name"/],
			[{ ...ok, type: null }, /invalid type/],
			[{ ...ok, group_name: 'a.b' }, /invalid group_name "a.b"/],
			[{ ...ok, data: null }, /data is SQL NULL/],
			[{ ...ok, source: '' }, /source is required/],
			[{ ...ok, id: '' }, /must not be empty/],
			[{ ...ok, headers: '[]' }, /headers must be a JSON object/],
			[{ ...ok, headers: '{"x-n": 1}' }, /invalid header "x-n"/],
			[{ ...ok, headers: '{"X-Up": "v"}' }, /header "X-Up"/],
			[{ ...ok, headers: '{"a b": "v"}' }, /invalid header "a b"/],
			[{ ...ok, headers: '{"x-line": "a\\nb"}' }, /invalid header "x-line"/],
			[{ ...ok, headers: '{"x-edge": " v"}' }, /invalid header "x-edge"/],
			[{ ...ok, type: `${topic}.g.dlq` }, /not ending in "\.dlq"/],
			[{ ...ok, group_name: 'dlq' }, /not "dlq"/],
			[{ ...ok, source: 'two\nlines' }, /source must be one line/],
			[{ ...ok, subject: ' padded' }, /subject must be one line/],
			[{ ...ok, dedup_key: '' }, /must not be empty/],
			[{ ...ok, dedup_window: '0 seconds' }, /dedup_window must be a positive interval/],
			[{ ...ok, dedup_window: null }, /dedup_window must be a positive interval/],
			[
				{ ...ok, headers: JSON.stringify({ 'x-big': 'x'.repeat(64 * 1024 * 1024 - 2048) }) },
				/the message is \d+ bytes \(body and headers\)/
			],
			[{ ...ok, headers: '{"ce-type": "other"}' }, /header "ce-type" is set by the function/],
			[{ ...ok, headers: '{"bk-requeued-from": "x"}' }, /header "bk-requeued-from" .* reserved/]
		];
		for (const [args, error] of cases) {
			await expect(callSql('publish', args)).rejects.toThrow(error);
		}
		await expect(callSql('enqueue', { ...ok, type: 'Bad' })).rejects.toThrow(/invalid type "Bad"/);
		await expect(callSql('publish', { ...ok, data: 'not json' })).rejects.toThrow(/json/i);
		expect((await driver.stats!(topic, group)).waiting).toBe(0);
		const { rows } = await admin.query(`SELECT 1 FROM "${schema}".groups WHERE topic = 'Bad'`);
		expect(rows).toHaveLength(0);
	} finally {
		await driver.close();
	}
});

test('ensure leaves the SQL functions alone when they are up to date', async () => {
	const xmins = async () =>
		(
			await admin.query(
				`SELECT p.proname, p.xmin::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
				WHERE n.nspname = $1 ORDER BY 1`,
				[schema]
			)
		).rows;
	const first = createDriver();
	await first.ensure({ topics: [] });
	const before = await xmins();
	expect(before.map((r) => r.proname)).toEqual(['_publish', 'enqueue', 'publish']);
	const second = createDriver();
	await second.ensure({ topics: [] });
	expect(await xmins()).toEqual(before);
	await Promise.all([first.close(), second.close()]);
});

test('with notify: false the driver sends no NOTIFY and no LISTEN, publishIn neither when told so', async () => {
	const pool = new Pool({ connectionString: DATABASE_URL, max: 4 });
	const sent: string[] = [];
	const spy = (target: object) => {
		const holder = target as { query: (...args: unknown[]) => unknown };
		const query = holder.query.bind(target);
		// pg's pool calls a client's query with a callback: pass every argument on.
		holder.query = (...args) => {
			sent.push(String((args[0] as { text?: string })?.text ?? args[0]));
			return query(...args);
		};
	};
	spy(pool);
	const connect = pool.connect.bind(pool);
	const recording: PgPool = {
		query: (text, values) => pool.query(text, values),
		connect: async () => {
			const client = await connect();
			spy(client);
			return client;
		}
	};
	const driver = postgres({ pool: recording, schema, pollIntervalMs: 50, notify: false });
	const [topic, group] = [`quiet.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		sent.length = 0; // ensure creates the functions, whose bodies mention pg_notify
		await driver.publish([message(topic), message(topic), message(topic), message(topic)]);
		const client = await recording.connect();
		try {
			await client.query('BEGIN');
			await publishIn(client, [message(topic)], { schema, notify: false });
			await client.query('COMMIT');
		} finally {
			client.release();
		}
		const iterator = driver
			.consume(subscriptionOf(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		const deliveries = [];
		for (let i = 0; i < 4; i++) {
			deliveries.push((await iterator.next()).value!);
		}
		await deliveries[0]!.ack();
		await deliveries[1]!.retry(0);
		await deliveries[2]!.release();
		await deliveries[3]!.deadLetter({});
		controller.abort();
		await iterator.return?.(undefined);
		expect(sent.length).toBeGreaterThan(5);
		expect(sent.filter((text) => /pg_notify|LISTEN|_publish\(.*true/is.test(text))).toEqual([]);
		// the flag reaches _publish as false
		expect(sent.some((text) => text.includes('$9::boolean'))).toBe(true);
	} finally {
		controller.abort();
		await driver.close();
		await pool.end();
	}
});

test('many concurrent single publishes wake a consumer that never polls, none left behind', async () => {
	const consumer = createDriver({ pollIntervalMs: 60_000 });
	const publisher = createDriver();
	const [topic, group] = [`burst.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await consumer.ensure({ topics: [{ name: topic, groups: [group] }] });
		const iterator = consumer
			.consume({ ...subscriptionOf(topic, group), maxInFlight: 100 }, controller.signal)
			[Symbol.asyncIterator]();
		const first = iterator.next();
		await sleep(300); // idle, parked on a one-minute poll timer
		// Waves of publishes, each wave while the NOTIFY of the previous one may be in flight.
		for (let wave = 0; wave < 5; wave++) {
			await Promise.all(Array.from({ length: 20 }, () => publisher.publish([message(topic)])));
			await sleep(wave * 3);
		}
		const seen = new Set<string>();
		const deadline = Date.now() + 5000;
		let next = first;
		while (seen.size < 100 && Date.now() < deadline) {
			const result = await Promise.race([next, sleep(deadline - Date.now()).then(() => undefined)]);
			if (!result || result.done) break;
			seen.add(result.value.id);
			await result.value.ack();
			next = iterator.next();
		}
		expect(seen.size).toBe(100);
	} finally {
		controller.abort();
		await Promise.all([consumer.close(), publisher.close()]);
	}
});

test('ensure drops the function signatures of earlier builds, so calls that leave out notify are not ambiguous', async () => {
	const driver = createDriver();
	const [topic, group] = [`upgrade.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		// What an older broker-kit leaves behind (or re-creates when it runs ensure after this one).
		await admin.query(`
			CREATE FUNCTION "${schema}"._publish(p_topics text[], p_ids text[], p_headers text[], p_bodies text[],
				p_not_before float8[], p_dedup_keys text[], p_dedup_window_ms float8, p_targets text[]) RETURNS void
				LANGUAGE sql AS 'SELECT NULL';
			CREATE FUNCTION "${schema}".publish(type text, data jsonb, source text, subject text DEFAULT NULL,
				id text DEFAULT NULL, run_at timestamptz DEFAULT NULL, dedup_key text DEFAULT NULL,
				group_name text DEFAULT NULL, headers jsonb DEFAULT '{}', dedup_window interval DEFAULT '24 hours')
				RETURNS text LANGUAGE sql AS 'SELECT NULL::text';
			CREATE FUNCTION "${schema}".enqueue(type text, data jsonb, source text, subject text DEFAULT NULL,
				id text DEFAULT NULL, run_at timestamptz DEFAULT NULL, dedup_key text DEFAULT NULL,
				headers jsonb DEFAULT '{}', dedup_window interval DEFAULT '24 hours')
				RETURNS text LANGUAGE sql AS 'SELECT NULL::text';`);
		await expect(
			admin.query(`SELECT "${schema}".publish('${topic}', '{}', 'test')`)
		).rejects.toThrow('not unique');
		await createDriver().ensure({ topics: [] });
		const { rows } = await admin.query(
			`SELECT p.oid::regprocedure::text AS signature FROM pg_proc p
			JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1 ORDER BY 1`,
			[schema]
		);
		expect(rows.map((r) => r.signature.replace(/^.*\./, '').split('(')[0]).sort()).toEqual([
			'_publish',
			'enqueue',
			'publish'
		]);
		expect(rows.every((r) => r.signature.endsWith('boolean)'))).toBe(true);

		// notify => false stores the message and sends no notification; the default does.
		const listener = await admin.connect();
		const heard: string[] = [];
		try {
			listener.on('notification', ({ payload }) => heard.push(payload ?? ''));
			await listener.query(`LISTEN "${schema}"`);
			await admin.query(
				`SELECT "${schema}".publish('${topic}', '{}', 'test', notify => false), "${schema}".enqueue('${topic}', '{}', 'test', notify => false)`
			);
			await sleep(200);
			expect(heard).toEqual([]);
			await admin.query(`SELECT "${schema}".publish('${topic}', '{}', 'test')`);
			await sleep(200);
			// enqueue declared the job group `default`, so publish reaches it too.
			expect(heard.sort()).toEqual([`${schema}:${topic}/default`, `${schema}:${topic}/${group}`]);
		} finally {
			await listener.query('UNLISTEN *');
			listener.release();
		}
		// Every call reached the group: the two quiet ones and the notifying one.
		expect((await driver.stats!(topic, group)).waiting).toBe(3);
	} finally {
		await driver.close();
	}
});

/** The first step of a consumer, the way a test looks at it. */
const firstOf = (driver: Driver, sub: Subscription, signal: AbortSignal) =>
	driver.consume(sub, signal)[Symbol.asyncIterator]().next();

// --- what a user gets wrong, and what the database does to the driver ----------------------------

const subscriptionOf = (topic: string, group: string, leaseMs = 5000) => ({
	topic,
	group,
	maxInFlight: 10,
	leaseMs,
	deadLetterTopic: `${topic}.${group}.dlq`
});

test('consume rejects a lease above the limit and a group that was never ensured', async () => {
	const driver = createDriver();
	const [topic, group] = [`misuse.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const controller = new AbortController();
		const day = driver.capabilities.lease.maxMs;
		await expect(
			firstOf(driver, subscriptionOf(topic, group, day + 1), controller.signal)
		).rejects.toThrow(RangeError);
		await expect(
			firstOf(driver, subscriptionOf(topic, group, day + 1), controller.signal)
		).rejects.toThrow(`leaseMs ${day + 1} is above the limit`);
		await expect(
			firstOf(driver, subscriptionOf(topic, 'nobody'), controller.signal)
		).rejects.toThrow('Group "nobody" of topic');
		await expect(
			firstOf(driver, subscriptionOf(topic, 'nobody'), controller.signal)
		).rejects.toThrow('call ensure()');
	} finally {
		await driver.close();
	}
});

test('a batch above the chunk size is stored atomically, and rolled back as a whole on failure', async () => {
	const driver = createDriver();
	const [topic, group] = [`chunks.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const big = () => message(topic, { body: new Uint8Array(20 * 1024 * 1024) });
		// Two 20 MiB bodies do not fit one 32 MiB statement: the driver sends two, in one transaction.
		await driver.publish([big(), big()]);
		expect((await driver.stats!(topic, group)).waiting).toBe(2);
		// A NUL character is valid JSON text but not a jsonb value: the second statement fails.
		const poison = message(topic, { headers: { 'x-bad': '\u0000' } });
		poison.body = new Uint8Array(20 * 1024 * 1024);
		await expect(driver.publish([big(), poison])).rejects.toThrow(/unicode|\\u0000/i);
		expect((await driver.stats!(topic, group)).waiting).toBe(2);
	} finally {
		await driver.close();
	}
}, 60_000);

test('publishIn splits a very large batch into several statements', async () => {
	const driver = createDriver();
	const [topic, group] = [`chunksin.${unique()}`, `g-${unique()}`];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const big = () => message(topic, { body: new Uint8Array(20 * 1024 * 1024) });
		await publishIn(admin, [big(), big()], { schema });
		expect((await driver.stats!(topic, group)).waiting).toBe(2);
	} finally {
		await driver.close();
	}
}, 60_000);

test('ensure reports a schema it cannot create and succeeds once the database allows it', async () => {
	const fresh = `${schema}_ro`;
	const good = new Pool({ connectionString: DATABASE_URL, max: 2 });
	const readOnly = new Pool({
		connectionString: DATABASE_URL,
		max: 2,
		options: '-c default_transaction_read_only=on'
	});
	pools.add(good);
	pools.add(readOnly);
	let writable = false;
	const pool: PgPool = {
		query: (text, values) => good.query(text, values),
		connect: () => (writable ? good : readOnly).connect()
	};
	const driver = postgres({ pool, schema: fresh });
	try {
		const topology = { topics: [{ name: `t.${unique()}`, groups: ['g'] }] };
		await expect(driver.ensure(topology)).rejects.toThrow(/read-only/);
		// The failure is not cached: the next call tries again.
		await expect(driver.ensure(topology)).rejects.toThrow(/read-only/);
		writable = true;
		await driver.ensure(topology);
		const { rows } = await admin.query(`SELECT count(*)::int AS n FROM "${fresh}".groups`);
		expect(rows[0]!.n).toBe(2);
	} finally {
		await driver.close();
		await Promise.all([endPool(good), endPool(readOnly)]);
		await admin.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
	}
});

test('roles without CREATE send and consume once an owner has set the schema up', async () => {
	const role = `bk_role_${unique()}`;
	const s = `"${schema}"`;
	// The grants documented on the driver page, for a role that sends and one that consumes.
	await admin.query(`CREATE ROLE ${role} LOGIN PASSWORD 'test'`);
	await admin.query(`
		GRANT USAGE ON SCHEMA ${s} TO ${role};
		GRANT SELECT, INSERT ON ${s}.groups TO ${role};
		GRANT SELECT, INSERT, UPDATE, DELETE ON ${s}.messages TO ${role};
		GRANT SELECT, INSERT, UPDATE, DELETE ON ${s}.dedup TO ${role};`);
	const url = new URL(DATABASE_URL);
	url.username = role;
	url.password = 'test';
	const pool = new Pool({ connectionString: url.href, max: 4 });
	pools.add(pool);
	const job = defineJob({ name: `least.${unique()}`, schema: z.object({ n: z.number() }) });
	const event = defineEvent({ type: `least.e.${unique()}`, schema: z.object({ n: z.number() }) });
	const owner = createDriver();
	await owner.ensure({
		topics: [
			{ name: job.name, groups: ['default'] },
			{ name: event.type, groups: ['g'] }
		]
	});
	const errors: unknown[] = [];
	const bus = createBus({
		driver: postgres({ pool, schema, pollIntervalMs: 100 }),
		source: 'least-rights',
		onError: (error) => errors.push(error)
	});
	try {
		const handled: number[] = [];
		const worker = bus.work(job, (p) => void handled.push(p.n));
		const subscriber = bus.subscribe(event, 'g', (p) => void handled.push(p.n));
		await Promise.all([worker.ready, subscriber.ready]);
		await bus.enqueue(job, { n: 1 }, { dedupKey: 'k' });
		await bus.publish(event, { n: 2 });
		for (const deadline = Date.now() + 5000; handled.length < 2 && Date.now() < deadline;) {
			await sleep(20);
		}
		expect(handled.sort()).toEqual([1, 2]);
		expect(errors).toEqual([]);
	} finally {
		await bus.close();
		await owner.close();
		await endPool(pool);
		await admin.query(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
	}
});

test('consumers keep polling when the LISTEN connection cannot be opened, and onError hears of it', async () => {
	const good = new Pool({ connectionString: DATABASE_URL, max: 4 });
	pools.add(good);
	let failConnect = false;
	const pool: PgPool = {
		query: (text, values) => good.query(text, values),
		connect: () => (failConnect ? Promise.reject(new Error('no more connections')) : good.connect())
	};
	const errors: unknown[] = [];
	const driver = postgres({ pool, schema, pollIntervalMs: 100, onError: (e) => errors.push(e) });
	const [topic, group] = [`listen.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		failConnect = true;
		const sent = message(topic);
		await driver.publish([sent]);
		const next = await firstOf(driver, subscriptionOf(topic, group), controller.signal);
		expect(next.value?.id).toBe(sent.id);
		expect(errors.map(String)).toContain('Error: no more connections');
	} finally {
		controller.abort();
		await driver.close();
		await endPool(good);
	}
});

test('a dropped LISTEN connection is reported to onError and listened on again', async () => {
	const app = `bk-listen-${unique()}`;
	const pool = new Pool({ connectionString: DATABASE_URL, max: 4, application_name: app });
	pools.add(pool);
	const errors: unknown[] = [];
	const driver = postgres({ pool, schema, pollIntervalMs: 60_000, onError: (e) => errors.push(e) });
	const [topic, group] = [`listen.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	const listeners = `SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND query LIKE 'LISTEN%'`;
	const waitFor = async (check: () => Promise<boolean>) => {
		for (const deadline = Date.now() + 5000; !(await check()) && Date.now() < deadline;) {
			await sleep(50);
		}
	};
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const first = firstOf(driver, subscriptionOf(topic, group), controller.signal);
		await waitFor(async () => (await admin.query(listeners, [app])).rows.length === 1);
		await admin.query(`SELECT pg_terminate_backend(pid) FROM (${listeners}) l`, [app]);
		await waitFor(async () => errors.length > 0);
		expect(String(errors[0])).toMatch(/terminat|ended/i);
		// It listens again, so a publish still wakes the consumer long before the 60 s poll.
		await waitFor(async () => (await admin.query(listeners, [app])).rows.length === 1);
		const sent = message(topic);
		await driver.publish([sent]);
		expect((await first).value?.id).toBe(sent.id);
	} finally {
		controller.abort();
		await driver.close();
		await endPool(pool);
	}
});

test('a delivery settled after the driver was closed resolves and changes nothing', async () => {
	const driver = createDriver();
	const [topic, group] = [`late.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		await driver.publish([message(topic)]);
		const delivery = (await firstOf(driver, subscriptionOf(topic, group), controller.signal))
			.value!;
		await driver.close();
		await expect(delivery.ack()).resolves.toBeUndefined();
		const { rows } = await admin.query(
			`SELECT count(*)::int AS n FROM "${schema}".messages WHERE topic = $1`,
			[topic]
		);
		expect(rows[0]!.n).toBe(1);
		await expect(driver.publish([message(topic)])).rejects.toThrow('closed');
		await expect(driver.ensure({ topics: [] })).rejects.toThrow('closed');
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('a failing claim query is reported to onError and the consumer carries on', async () => {
	const good = new Pool({ connectionString: DATABASE_URL, max: 4 });
	pools.add(good);
	let failures = 1;
	const pool: PgPool = {
		query: (text, values) =>
			failures > 0 && text.includes('SKIP LOCKED')
				? (failures--, Promise.reject(new Error('claim boom')))
				: good.query(text, values),
		connect: () => good.connect()
	};
	const errors: unknown[] = [];
	const driver = postgres({ pool, schema, pollIntervalMs: 50, onError: (e) => errors.push(e) });
	const [topic, group] = [`claimfail.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const sent = message(topic);
		await driver.publish([sent]);
		const next = await firstOf(driver, subscriptionOf(topic, group), controller.signal);
		expect(next.value?.id).toBe(sent.id);
		expect(errors.map(String)).toEqual(['Error: claim boom']);
	} finally {
		controller.abort();
		await driver.close();
		await endPool(good);
	}
});

test('a row whose headers are not an object is dead-lettered, not retried forever', async () => {
	const job = defineJob({ name: `raw.${unique()}`, schema: z.object({}) });
	const bus = createBus({ driver: createDriver(), source: 'ts', onError: () => {} });
	try {
		await bus.enqueue(job, {});
		// Another program broke the row: JSON null instead of an object of headers.
		await admin.query(`UPDATE ${schema}.messages SET headers = 'null'::jsonb WHERE topic = $1`, [
			job.name
		]);
		let handled = 0;
		bus.work(job, () => void handled++, { backoff: () => 5 });
		const reasons: (string | undefined)[] = [];
		bus.deadLetters(job).consume((letter) => void reasons.push(letter.reason));
		for (const deadline = Date.now() + 5000; reasons.length === 0 && Date.now() < deadline;) {
			await sleep(20);
		}
		expect(reasons).toEqual(['invalid-message']);
		expect(handled).toBe(0);
	} finally {
		await bus.close();
	}
});

test('expired dedup keys are swept in full, by a consumer as well as by a sender', async () => {
	const topic = `sweep.${unique()}`;
	const setup = createDriver();
	await setup.ensure({ topics: [{ name: topic, groups: ['g'] }] });
	await setup.close();
	// More than one sweep batch, as publishIn or the SQL functions leave them behind.
	const expired = async (count: number) => {
		await admin.query(
			`INSERT INTO "${schema}".dedup (topic, dedup_key, expires_at)
			SELECT $1, $2 || n, now() - interval '1 minute' FROM generate_series(1, $3) n`,
			[topic, unique(), count]
		);
	};
	const left = async () =>
		Number(
			(
				await admin.query(
					`SELECT count(*) AS n FROM "${schema}".dedup WHERE topic = $1 AND expires_at < now()`,
					[topic]
				)
			).rows[0].n
		);

	await expired(2500);
	const sender = createDriver();
	await sender.ensure({ topics: [{ name: topic, groups: ['g'] }] });
	await sender.publish([message(topic, { dedupKey: unique() })]);
	for (let i = 0; i < 50 && (await left()) > 0; i++) await sleep(100);
	expect(await left()).toBe(0);
	await sender.close();

	await expired(1500);
	const consumer = createDriver();
	await consumer.ensure({ topics: [{ name: topic, groups: ['g'] }] });
	await readOne(consumer, topic, 'g', 500);
	for (let i = 0; i < 50 && (await left()) > 0; i++) await sleep(100);
	expect(await left()).toBe(0);
	await consumer.close();
}, 20_000);

test('a claim query that keeps failing is retried less and less often, and a success resets it', async () => {
	const good = new Pool({ connectionString: DATABASE_URL, max: 4 });
	pools.add(good);
	let failing = true;
	const claims: number[] = [];
	const pool: PgPool = {
		query: (text, values) => {
			if (!text.includes('SKIP LOCKED')) return good.query(text, values);
			claims.push(Date.now());
			return failing ? Promise.reject(new Error('claim boom')) : good.query(text, values);
		},
		connect: () => good.connect()
	};
	const driver = postgres({ pool, schema, pollIntervalMs: 50, notify: false, onError: () => {} });
	const [topic, group] = [`backoff.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const next = firstOf(driver, subscriptionOf(topic, group), controller.signal);
		await sleep(1600);
		// 50, 100, 200, 400, 800 ms: six attempts, where a fixed interval would make about 30.
		expect(claims.length).toBeGreaterThanOrEqual(5);
		expect(claims.length).toBeLessThanOrEqual(7);
		failing = false;
		const sent = message(topic);
		await driver.publish([sent]);
		expect((await next).value?.id).toBe(sent.id);
	} finally {
		controller.abort();
		await driver.close();
		await endPool(good);
	}
});

test('an onError that throws does not become an unhandled rejection', async () => {
	const good = new Pool({ connectionString: DATABASE_URL, max: 4 });
	pools.add(good);
	let failures = 1;
	const pool: PgPool = {
		query: (text, values) =>
			failures > 0 && text.includes('SKIP LOCKED')
				? (failures--, Promise.reject(new Error('claim boom')))
				: good.query(text, values),
		connect: () => good.connect()
	};
	const unhandled: unknown[] = [];
	const onUnhandled = (reason: unknown) => unhandled.push(reason);
	process.on('unhandledRejection', onUnhandled);
	const driver = postgres({
		pool,
		schema,
		pollIntervalMs: 50,
		onError: () => {
			throw new Error('logger down');
		}
	});
	const [topic, group] = [`throwing.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	const logged = console.error;
	console.error = () => {};
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const sent = message(topic);
		await driver.publish([sent]);
		expect((await firstOf(driver, subscriptionOf(topic, group), controller.signal)).value?.id).toBe(
			sent.id
		);
		await sleep(50);
		expect(unhandled).toEqual([]);
	} finally {
		console.error = logged;
		process.off('unhandledRejection', onUnhandled);
		controller.abort();
		await driver.close();
		await endPool(good);
	}
});

test('NOTIFY goes out on the channel named after the schema', async () => {
	const driver = createDriver();
	const [topic, group] = [`channel.${unique()}`, `g-${unique()}`];
	const listener = await admin.connect();
	const heard: string[] = [];
	try {
		listener.on('notification', ({ channel, payload }) => heard.push(`${channel} ${payload}`));
		await listener.query(`LISTEN "${schema}"`);
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		await driver.publish([message(topic)]);
		await sleep(200);
		expect(heard).toEqual([`${schema} ${schema}:${topic}/${group}`]);
	} finally {
		await listener.query('UNLISTEN *');
		listener.release();
		await driver.close();
	}
});

test('a delayed message is on time for a consumer that polls less often than the sender', async () => {
	const sender = createDriver({ pollIntervalMs: 200 });
	const consumer = createDriver({ pollIntervalMs: 20_000 });
	const [topic, group] = [`lazy.${unique()}`, `g-${unique()}`];
	const controller = new AbortController();
	try {
		await consumer.ensure({ topics: [{ name: topic, groups: [group] }] });
		const next = firstOf(consumer, subscriptionOf(topic, group), controller.signal);
		await sleep(300); // asleep until its next poll by now
		const due = Date.now() + 1000;
		await sender.publish([message(topic, { notBefore: due })]);
		const result = await Promise.race([next, sleep(5000).then(() => undefined)]);
		expect(result?.done).toBe(false);
		expect(Date.now() - due).toBeLessThan(1000);
	} finally {
		controller.abort();
		await Promise.all([sender.close(), consumer.close()]);
	}
});

test('SQL publish refuses the same edge spaces as the library, whatever the locale and string settings', async () => {
	const driver = createDriver();
	const [topic, group] = [`spaces.${unique()}`, `g-${unique()}`];
	const client = await admin.connect();
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const refused = async (subject: string) =>
			client
				.query(`SELECT "${schema}".publish($1, '{}', 'orders', subject => $2)`, [topic, subject])
				.then(() => false)
				.catch((error: Error) => /subject must be one line/.test(error.message) || error.message);
		const characters = Array.from({ length: 0xffff }, (_, i) => String.fromCharCode(i + 1)).filter(
			(c) => /\s/.test(c) || ['\u0085', '\u200b', 'é', 's', 'u'].includes(c)
		);
		for (const setting of ['on', 'off']) {
			await client.query(`SET standard_conforming_strings = ${setting}`);
			for (const c of characters) {
				const code = `U+${c.charCodeAt(0).toString(16)} ${setting}`;
				expect([code, await refused(`${c}x`)]).toEqual([code, /\s/.test(c)]);
				expect([code, await refused(`x${c}`)]).toEqual([code, /\s/.test(c)]);
			}
		}
	} finally {
		await client.query('RESET standard_conforming_strings');
		client.release();
		await driver.close();
	}
});
