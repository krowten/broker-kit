import type { AddressInfo, Server, Socket } from 'node:net';
import type { RedisClientType, RedisClusterType } from 'redis';

import type { Delivery, Driver, Subscription } from '../../driver.ts';
import type { RedisEntryFormat } from './index.ts';

import { sleep } from 'bun';
import { afterAll, describe, expect, test } from 'bun:test';
import { createServer, connect as netConnect } from 'node:net';
import { createClient, createCluster } from 'redis';
import { z } from 'zod';

import { conformanceScenarios } from '../../conformance/index.ts';
import { createBus, defineJob } from '../../index.ts';
import { redis } from './index.ts';

const { REDIS_URL = 'redis://localhost:6379', REDIS_CLUSTER_URL = 'redis://localhost:7001' } =
	process.env;

// Other test runs share these servers: every key of this run lives under its own prefix.
const prefix = `bk-test-${crypto.randomUUID().slice(0, 8)}`;
const standalone: RedisClientType[] = [];
const clusters: RedisClusterType[] = [];

async function connect(): Promise<RedisClientType> {
	const client = createClient({ url: REDIS_URL }) as RedisClientType;
	client.on('error', () => {});
	await client.connect();
	standalone.push(client);
	return client;
}

async function connectCluster(): Promise<RedisClusterType> {
	const cluster = createCluster({ rootNodes: [{ url: REDIS_CLUSTER_URL }] }) as RedisClusterType;
	cluster.on('error', () => {});
	await cluster.connect();
	clusters.push(cluster);
	return cluster;
}

/** Another program's layout: the message in two fields of its own. */
const twoFields: RedisEntryFormat = {
	encode: (_topic, { id, headers, body }) => ({
		meta: JSON.stringify({ id, headers }),
		data: body
	}),
	decode: (_topic, fields) => {
		const meta = fields.get('meta');
		if (!meta) return undefined;
		const { id, headers } = JSON.parse(new TextDecoder().decode(meta));
		return { id, headers, body: fields.get('data') ?? new Uint8Array() };
	}
};

const configurations = {
	standalone: async () => redis({ client: await connect(), prefix, pollIntervalMs: 200 }),
	cluster: async () => redis({ client: await connectCluster(), prefix, pollIntervalMs: 200 }),
	'entry format': async () =>
		redis({ client: await connect(), prefix, pollIntervalMs: 200, entryFormat: twoFields })
};

afterAll(async () => {
	const admin = await connect();
	for await (const keys of admin.scanIterator({ MATCH: `${prefix}:*`, COUNT: 1000 })) {
		if (keys.length) await admin.unlink(keys);
	}
	const cluster = await connectCluster();
	for (const master of cluster.masters) {
		const node = await cluster.nodeClient(master);
		// Keys of one node span many slots: unlink them one by one.
		for await (const keys of node.scanIterator({ MATCH: `${prefix}:*`, COUNT: 1000 })) {
			for (const key of keys) await node.unlink(key);
		}
	}
	await Promise.all(
		[...standalone, ...clusters].map((client) => (client.isOpen ? client.close() : undefined))
	);
});

const uid = () => crypto.randomUUID().slice(0, 8);

const subscription = (topic: string, group: string, leaseMs: number): Subscription => ({
	topic,
	group,
	maxInFlight: 10,
	leaseMs,
	deadLetterTopic: `${topic}.${group}.dlq`
});

const message = (topic: string) => {
	const id = crypto.randomUUID();
	return { id, topic, headers: { 'ce-id': id }, body: new TextEncoder().encode(id) };
};

/** Collects deliveries of one consume call in the background until stopped. */
function collect(driver: Driver, sub: Subscription, onDelivery: (d: Delivery) => Promise<void>) {
	const controller = new AbortController();
	const done = (async () => {
		for await (const delivery of driver.consume(sub, controller.signal)) await onDelivery(delivery);
	})();
	return { stop: () => (controller.abort(), done) };
}

for (const [name, createDriver] of Object.entries(configurations)) {
	describe(name, async () => {
		for (const s of await conformanceScenarios({ createDriver, leaseMs: 1000 })) {
			(s.skip ? test.skip : test)(s.name, s.run, 30_000);
		}

		test('a retry delay longer than the lease does not redeliver early or twice', async () => {
			const driver = await createDriver();
			try {
				const [topic, group] = [`t-${uid()}`, `g-${uid()}`];
				await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
				const sent = message(topic);
				await driver.publish([sent]);
				const seen: Array<{ attempt: number; at: number }> = [];
				let retriedAt = 0;
				const consumer = collect(driver, subscription(topic, group, 300), async (d) => {
					seen.push({ attempt: d.attempt, at: Date.now() });
					if (d.attempt === 1) {
						retriedAt = Date.now();
						await d.retry(1500);
					} else {
						await d.ack();
					}
				});
				await sleep(3000);
				await consumer.stop();
				expect(seen.map((s) => s.attempt)).toEqual([1, 2]);
				expect(seen[1]!.at - retriedAt).toBeGreaterThanOrEqual(1450);
				expect(await driver.stats!(topic, group)).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
			} finally {
				await driver.close();
			}
		}, 10_000);

		test('entries left by consumers that all died reach a consumer started later', async () => {
			const [topic, group] = [`t-${uid()}`, `g-${uid()}`];
			const sent = Array.from({ length: 6 }, () => message(topic));
			const dead = [await createDriver(), await createDriver()];
			await dead[0]!.ensure({ topics: [{ name: topic, groups: [group] }] });
			await dead[0]!.publish(sent);
			let taken = 0;
			for (const driver of dead) {
				const sub = { ...subscription(topic, group, 300), maxInFlight: 3 };
				const iterator = driver.consume(sub, new AbortController().signal)[Symbol.asyncIterator]();
				for (let i = 0; i < 3; i++) if (!(await iterator.next()).done) taken++;
				// A crash: nothing is settled, the signal never aborts.
				await driver.close();
			}
			expect(taken).toBe(6);
			await sleep(500);
			const survivor = await createDriver();
			try {
				const got = new Map<string, number>();
				const consumer = collect(survivor, subscription(topic, group, 300), async (d) => {
					got.set(d.id, d.attempt);
					await d.ack();
				});
				for (const end = Date.now() + 5000; got.size < 6 && Date.now() < end;) await sleep(50);
				await consumer.stop();
				expect([...got.keys()].sort()).toEqual(sent.map((m) => m.id).sort());
				expect(new Set(got.values())).toEqual(new Set([2]));
			} finally {
				await survivor.close();
			}
		}, 15_000);
	});
}

describe('dead connections', () => {
	const subscription = (topic: string): Subscription => ({
		topic,
		group: 'g',
		maxInFlight: 1,
		leaseMs: 5000,
		deadLetterTopic: `${topic}.g.dlq`
	});

	test('a client closed for good fails consume with a message that names the cause', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = `t-${crypto.randomUUID().slice(0, 8)}`;
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const controller = new AbortController();
		const next = driver
			.consume(subscription(topic), controller.signal)
			[Symbol.asyncIterator]()
			.next();
		await sleep(300);
		client.destroy();
		await expect(next).rejects.toThrow(/client passed to the driver is closed/);
		controller.abort();
	});
});

describe('driver specifics', () => {
	const consume = (driver: Driver, sub: Subscription, signal: AbortSignal) =>
		driver.consume(sub, signal)[Symbol.asyncIterator]();
	const sub = (topic: string, over: Partial<Subscription> = {}): Subscription => ({
		topic,
		group: 'g',
		maxInFlight: 5,
		leaseMs: 5000,
		deadLetterTopic: `${topic}.g.dlq`,
		...over
	});
	const topicName = () => `t-${uid()}`;

	test('a message above the size limit is rejected and names the size', async () => {
		const driver = await configurations.standalone();
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const big = { ...message(topic), body: new Uint8Array(16 * 1024 * 1024 + 1) };
		await expect(driver.publish([big])).rejects.toThrow(/bytes with headers, the limit is/);
		await driver.close();
	});

	test('consume on a topic that was never ensured fails instead of hanging', async () => {
		const driver = await configurations.standalone();
		const controller = new AbortController();
		const next = consume(driver, sub(topicName()), controller.signal).next();
		await expect(next).rejects.toThrow(/NOGROUP/);
		controller.abort();
		await driver.close();
	});

	test('a script evicted from the server cache is loaded again', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const sent = message(topic);
		await driver.publish([sent]);
		await client.scriptFlush();
		const controller = new AbortController();
		const got = await consume(driver, sub(topic), controller.signal).next();
		expect(got.done).toBe(false);
		await client.scriptFlush();
		if (!got.done) await got.value.ack();
		expect(await driver.stats!(topic, 'g')).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
		controller.abort();
		await driver.close();
	});

	test('entries read beyond the in-flight limit go back and are delivered later', async () => {
		const driver = await configurations.standalone();
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		// One entry in the shared stream and one in the group's own: a single read returns both.
		const [shared, targeted] = [message(topic), { ...message(topic), group: 'g' }];
		await driver.publish([shared, targeted]);
		const controller = new AbortController();
		const iterator = consume(driver, sub(topic, { maxInFlight: 1 }), controller.signal);
		const first = await iterator.next();
		if (first.done) throw new Error('expected a delivery');
		const second = iterator.next();
		// The slot is taken, so the second entry of the same read is handed back until it frees up.
		await sleep(300);
		expect(await driver.stats!(topic, 'g')).toMatchObject({ inFlight: 1 });
		await first.value.ack();
		const next = await second;
		if (next.done) throw new Error('expected a second delivery');
		await next.value.ack();
		expect([first.value.id, next.value.id].sort()).toEqual([shared.id, targeted.id].sort());
		// Handed back unseen, so it is not counted as a failed attempt.
		expect(next.value.attempt).toBe(1);
		controller.abort();
		await driver.close();
	}, 10_000);

	test('an entry read beyond the free slots goes back at once, not after its lease', async () => {
		const driver = await configurations.standalone();
		const other = await configurations.standalone();
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		// One entry in each of the group's two streams: a single read returns both.
		const [shared, targeted] = [message(topic), { ...message(topic), group: 'g' }];
		await driver.publish([shared, targeted]);
		const tight = sub(topic, { maxInFlight: 1, leaseMs: 1000 });
		const first = new AbortController();
		const busy = await consume(driver, tight, first.signal).next();
		if (busy.done) throw new Error('expected a delivery');
		// The first consumer is still busy: the second takes the other entry long before a lease
		// could expire, and as its first attempt.
		const second = new AbortController();
		const startedAt = Date.now();
		const got = await consume(other, tight, second.signal).next();
		if (got.done) throw new Error('expected the other entry');
		expect(Date.now() - startedAt).toBeLessThan(800);
		expect(got.value.attempt).toBe(1);
		expect([busy.value.id, got.value.id].sort()).toEqual([shared.id, targeted.id].sort());
		await Promise.all([busy.value.ack(), got.value.ack()]);
		expect(await driver.stats!(topic, 'g')).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
		first.abort();
		second.abort();
		await Promise.all([driver.close(), other.close()]);
	}, 10_000);

	test('a released entry waits for the next consumer, and the one that released it is forgotten', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const sent = message(topic);
		await driver.publish([sent]);
		const first = consume(driver, sub(topic), new AbortController().signal);
		const got = await first.next();
		if (got.done) throw new Error('expected a delivery');
		await got.value.release();
		await first.return?.(undefined);
		expect(await driver.stats!(topic, 'g')).toEqual({ waiting: 1, inFlight: 0, delayed: 0 });
		const consumers = await client.xInfoConsumers(`${prefix}:{${topic}}:stream`, 'g');
		expect(consumers.map((c) => c.name)).toEqual(['released']);
		// The lease is 5 s: only a release, not an expired lease, hands it over this soon.
		const controller = new AbortController();
		const again = await consume(driver, sub(topic), controller.signal).next();
		if (again.done) throw new Error('expected a second delivery');
		expect([again.value.id, again.value.attempt]).toEqual([sent.id, 2]);
		await again.value.ack();
		expect(await driver.stats!(topic, 'g')).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
		controller.abort();
		await driver.close();
	}, 10_000);

	test('entryFormat lays out topic stream entries; retries and dead letters keep the own layout', async () => {
		const client = await connect();
		const decoded: string[] = [];
		const entryFormat: RedisEntryFormat = {
			encode: twoFields.encode,
			decode: (name, fields) => (decoded.push(name), twoFields.decode(name, fields))
		};
		const driver = redis({ client, prefix, pollIntervalMs: 200, entryFormat });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const sent = message(topic);
		await driver.publish([sent]);
		const raw = (await client.xRange(`${prefix}:{${topic}}:stream`, '-', '+')) ?? [];
		expect(raw.map((e) => Object.keys(e.message ?? {}).sort())).toEqual([['data', 'meta']]);

		const controller = new AbortController();
		const iterator = consume(driver, sub(topic), controller.signal);
		const first = await iterator.next();
		if (first.done) throw new Error('expected a delivery');
		expect([first.value.id, first.value.attempt, first.value.headers]).toEqual([
			sent.id,
			1,
			sent.headers
		]);
		expect(first.value.body).toEqual(sent.body);
		await first.value.retry(1);
		const second = await iterator.next();
		if (second.done) throw new Error('expected the retry');
		expect([second.value.id, second.value.attempt, second.value.headers]).toEqual([
			sent.id,
			2,
			sent.headers
		]);
		expect(second.value.body).toEqual(sent.body);
		await second.value.deadLetter({ 'bk-reason': 'test' });
		const letters = (await client.xRange(`${prefix}:{${topic}.g.dlq}:stream`, '-', '+')) ?? [];
		expect(letters.map((e) => [e.message?.id, e.message?.body])).toEqual([
			[sent.id, new TextDecoder().decode(sent.body)]
		]);
		expect(JSON.parse(letters[0]?.message?.headers ?? '{}')).toEqual({
			...sent.headers,
			'bk-reason': 'test'
		});
		// Reading the dead letter does not go through the format.
		const dlq = consume(driver, sub(`${topic}.g.dlq`, { group: 'dlq' }), controller.signal);
		const letter = (await dlq.next()).value!;
		expect(letter.id).toBe(sent.id);
		await letter.ack();
		expect(decoded).toEqual([topic]);
		controller.abort();
		await driver.close();
	}, 10_000);

	test('with entryFormat, entries in the own layout are read too, and unreadable ones lose their headers', async () => {
		const client = await connect();
		const plain = redis({ client, prefix, pollIntervalMs: 200 });
		const formatted = redis({ client, prefix, pollIntervalMs: 200, entryFormat: twoFields });
		const topic = topicName();
		await plain.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const [own, other] = [message(topic), message(topic)];
		await plain.publish([own]);
		await formatted.publish([other]);
		// Neither layout: no known fields, and a decode that throws on a broken `meta`.
		const stream = `${prefix}:{${topic}}:stream`;
		await client.xAdd(stream, '*', { foo: 'bar' });
		await client.xAdd(stream, '*', { meta: 'not json' });
		// A decode that returns no id: read as the own layout, and it can still be dead-lettered.
		await client.xAdd(stream, '*', { meta: '{"headers":{}}' });
		const controller = new AbortController();
		const iterator = consume(formatted, sub(topic), controller.signal);
		const got: Delivery[] = [];
		for (let i = 0; i < 5; i++) {
			const next = await iterator.next();
			if (next.done) throw new Error('expected five deliveries');
			got.push(next.value);
		}
		expect(got.map((d) => d.id).slice(0, 2)).toEqual([own.id, other.id]);
		expect(got.map((d) => d.headers)).toEqual([own.headers, other.headers, {}, {}, {}]);
		for (const d of got.slice(0, 4)) await d.ack();
		await got[4]!.deadLetter({ 'bk-dead-letter-reason': 'invalid-message' });
		const letters = (await client.xRange(`${prefix}:{${topic}.g.dlq}:stream`, '-', '+')) ?? [];
		expect(letters).toHaveLength(1);
		expect(await formatted.stats!(topic, 'g')).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
		controller.abort();
		await Promise.all([plain.close(), formatted.close()]);
	}, 10_000);

	test('headers that are valid JSON but not an object are read as none', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		// Spread into the letter's headers, a string would add one header per character.
		await client.xAdd(`${prefix}:{${topic}}:stream`, '*', {
			id: 'x',
			headers: '"abc"',
			body: '{}'
		});
		const controller = new AbortController();
		const delivery = (await consume(driver, sub(topic), controller.signal).next()).value!;
		expect(delivery.headers).toEqual({});
		await delivery.deadLetter({ 'bk-dead-letter-reason': 'invalid-message' });
		const [letter] = (await client.xRange(`${prefix}:{${topic}.g.dlq}:stream`, '-', '+')) ?? [];
		expect(JSON.parse(letter!.message.headers!)).toEqual({
			'bk-dead-letter-reason': 'invalid-message'
		});
		controller.abort();
		await driver.close();
	});

	test('stats counts a long backlog after a deletion leaves the group lag unknown', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const stream = `${prefix}:{${topic}}:stream`;
		const add = client.multi();
		for (let i = 0; i < 2500; i++) add.xAdd(stream, '*', { id: `m${i}`, headers: '{}', body: '' });
		const ids = (await add.exec()) as unknown as string[];
		// A deleted entry the group has not read yet: XINFO reports its lag as unknown.
		await client.xDel(stream, ids[10]!);
		expect(await driver.stats!(topic, 'g')).toMatchObject({ waiting: 2499, inFlight: 0 });
		await driver.close();
	});

	test('a delayed message for several groups is stored once, only for broker-kit groups, and deleted after the last', async () => {
		const client = await connect();
		const encoded: string[] = [];
		const entryFormat: RedisEntryFormat = {
			encode: (name, message) => (encoded.push(name), twoFields.encode(name, message)),
			decode: twoFields.decode
		};
		const driver = redis({ client, prefix, pollIntervalMs: 100, entryFormat });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['a', 'b', 'c'] }] });
		// A group of another program on the topic stream, with no private stream of broker-kit's.
		await client.xGroupCreate(`${prefix}:{${topic}}:stream`, 'foreign', '$');
		const sent = { ...message(topic), notBefore: Date.now() + 500 };
		await driver.publish([sent]);
		expect(encoded).toEqual([]);
		const keys = async (pattern: string) => {
			const found: string[] = [];
			for await (const batch of client.scanIterator({ MATCH: `${prefix}:{${topic}}:${pattern}` })) {
				found.push(...batch);
			}
			return found.sort();
		};
		expect(await keys('delayed:*')).toHaveLength(1);
		expect(await keys('g:*:shared')).toEqual(
			['a', 'b', 'c'].map((g) => `${prefix}:{${topic}}:g:${g}:shared`)
		);
		// Version 0.1 reads `delayed` and takes every member for a whole message: it must not see these.
		expect(await keys('g:*:delayed')).toEqual([]);
		expect((await driver.stats!(topic, 'a')).delayed).toBe(1);

		const controller = new AbortController();
		for (const group of ['a', 'b', 'c']) {
			const delivery = (await consume(driver, sub(topic, { group }), controller.signal).next())
				.value!;
			expect([delivery.id, delivery.headers, delivery.body]).toEqual([
				sent.id,
				sent.headers,
				sent.body
			]);
			await delivery.ack();
		}
		expect(await keys('delayed:*')).toEqual([]);
		controller.abort();
		await driver.close();
	}, 10_000);

	test('an entryFormat that encodes no fields fails publish', async () => {
		const driver = redis({
			client: await connect(),
			prefix,
			entryFormat: { encode: () => ({}), decode: () => undefined }
		});
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await expect(driver.publish([message(topic)])).rejects.toThrow(/encode gave no fields/);
		await driver.close();
	});

	test('a RESP2 client reads entries as well', async () => {
		const client = createClient({ url: REDIS_URL, RESP: 2 } as never) as unknown as RedisClientType;
		client.on('error', () => {});
		await client.connect();
		standalone.push(client);
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const sent = message(topic);
		await driver.publish([sent]);
		const controller = new AbortController();
		const got = await consume(driver, sub(topic), controller.signal).next();
		expect(got.done || got.value.id).toBe(sent.id);
		if (!got.done) {
			expect(new TextDecoder().decode(got.value.body)).toBe(sent.id);
			await got.value.ack();
		}
		controller.abort();
		await driver.close();
	});

	test('consume ends with the error after a server restart, and close does not hang', async () => {
		// A TCP proxy in front of Redis stands in for a server that restarts: while it is down,
		// reconnecting fails with ECONNREFUSED, as during a real restart.
		const target = new URL(REDIS_URL);
		const sockets = new Set<Socket>();
		let server: Server | undefined;
		const listen = (port = 0) =>
			new Promise<number>((resolve) => {
				server = createServer((socket) => {
					const upstream = netConnect(Number(target.port || 6379), target.hostname);
					for (const s of [socket, upstream]) {
						sockets.add(s);
						s.on('error', () => {});
						s.on('close', () => (s === socket ? upstream : socket).destroy());
					}
					socket.pipe(upstream).pipe(socket);
				});
				server.listen(port, '127.0.0.1', () => resolve((server!.address() as AddressInfo).port));
			});
		const stop = () => {
			for (const s of sockets) s.destroy();
			sockets.clear();
			return new Promise<void>((resolve) => server!.close(() => resolve()));
		};
		const port = await listen();
		const client = createClient({
			url: `redis://127.0.0.1:${port}`,
			socket: { reconnectStrategy: () => 200 }
		}) as unknown as RedisClientType;
		client.on('error', () => {});
		await client.connect();
		const driver = redis({ client, prefix, pollIntervalMs: 5000 });
		const topic = topicName();
		try {
			await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
			const controller = new AbortController();
			// Caught at once: it rejects while the server is still down.
			const outcome = consume(driver, sub(topic), controller.signal)
				.next()
				.then(
					() => undefined,
					(error: unknown) => error
				);
			await sleep(300);
			await stop();
			await sleep(1000);
			await listen(port);
			const settled = await Promise.race([outcome, sleep(5000).then(() => 'still waiting')]);
			expect(String(settled)).toMatch(/Socket closed unexpectedly/);
			controller.abort();
			await driver.close();
		} finally {
			client.destroy();
			if (server?.listening) await stop();
		}
	}, 15_000);

	test('publish to a stream the server lost fails; a topic ensured without groups still drops', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const [lost, empty] = [topicName(), topicName()];
		await driver.ensure({
			topics: [
				{ name: lost, groups: ['g'] },
				{ name: empty, groups: [] }
			]
		});
		// No group yet: dropped, as on every driver, but the stream exists to tell it from a lost one.
		await driver.publish([message(empty)]);
		expect(await client.xLen(`${prefix}:{${empty}}:stream`)).toBe(0);
		await client.del(`${prefix}:{${lost}}:stream`);
		await expect(driver.publish([message(lost)])).rejects.toThrow(/does not exist.*ensure\(\)/);
		await driver.ensure({ topics: [{ name: lost, groups: ['g'] }] });
		await driver.publish([message(lost)]);
		expect(await client.xLen(`${prefix}:{${lost}}:stream`)).toBe(1);
		await driver.close();
	});

	test('a dead letter to a deleted dead-letter stream recreates it instead of losing the letter', async () => {
		const client = await connect();
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const dead = `${prefix}:{${topic}.g.dlq}:stream`;
		await client.del(dead);
		await driver.publish([message(topic)]);
		const controller = new AbortController();
		const got = await consume(driver, sub(topic), controller.signal).next();
		if (got.done) throw new Error('expected a delivery');
		await got.value.deadLetter({});
		expect(await client.xLen(dead)).toBe(1);
		expect((await client.xInfoGroups(dead)).map((g) => g.name)).toEqual(['dlq']);
		controller.abort();
		await driver.close();
	});

	test('a dead-letter topic on another shard fails the dead-letter, not the consume', async () => {
		const driver = await configurations.cluster();
		const topic = topicName();
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await driver.publish([message(topic)]);
		const controller = new AbortController();
		const got = await consume(
			driver,
			sub(topic, { deadLetterTopic: `elsewhere-${uid()}` }),
			controller.signal
		).next();
		if (got.done) throw new Error('expected a delivery');
		await expect(got.value.deadLetter({})).rejects.toThrow(/another shard/);
		await got.value.ack();
		controller.abort();
		await driver.close();
	});
});

test('an entry another program wrote with broken fields is dead-lettered, not retried forever', async () => {
	const client = await connect();
	const job = defineJob({ name: `raw.${uid()}`, schema: z.object({}) });
	const bus = createBus({ driver: redis({ client, prefix }), source: 'ts', onError: () => {} });
	try {
		await bus.enqueue(job, {});
		// Headers that are not JSON, an attempt that is not a number, no id and no body.
		await client.xAdd(`${prefix}:{${job.name}}:stream`, '*', {
			headers: 'not json',
			attempt: 'abc'
		});
		let handled = 0;
		bus.work(job, () => void handled++, { backoff: () => 5 });
		const reasons: (string | undefined)[] = [];
		bus.deadLetters(job).consume((letter) => void reasons.push(letter.reason));
		for (const deadline = Date.now() + 5000; reasons.length === 0 && Date.now() < deadline;) {
			await sleep(20);
		}
		await sleep(100);
		expect(reasons).toEqual(['invalid-message']);
		expect(handled).toBe(1);
	} finally {
		await bus.close();
	}
});
