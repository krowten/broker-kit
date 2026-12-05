import type { Message } from 'rhea';
import type { Driver, Subscription } from '../../driver.ts';
import type { RabbitmqConnection } from './index.ts';

import { connect, listen, sleep } from 'bun';
import { afterAll, expect, test } from 'bun:test';
import rhea from 'rhea';

import { conformanceScenarios } from '../../conformance/index.ts';
import { rabbitmq } from './index.ts';

const {
	AMQP_URL = 'amqp://broker_kit:broker_kit@localhost:5672',
	AMQP_MANAGEMENT_URL = 'http://broker_kit:broker_kit@localhost:15672'
} = process.env;

// Every scenario draws fresh topic names, and each driver gets a prefix of its own so that
// the queues this file creates can be found and removed.
const prefix = `bkt${crypto.randomUUID().slice(0, 8)}`;

// Removes what the tests created, one HTTP call per queue and exchange (about 4 s for the whole
// file, close to the default hook timeout). Best effort: the management plugin may be off.
afterAll(async () => {
	const { username, password, origin } = new URL(AMQP_MANAGEMENT_URL);
	const authorization = `Basic ${btoa(`${username}:${password}`)}`;
	const call = (path: string, method = 'GET') =>
		fetch(`${origin}/api/${path}`, { method, headers: { authorization } });
	try {
		for (const kind of ['queues', 'exchanges']) {
			const items = (await (await call(`${kind}/%2F`)).json()) as Array<{ name: string }>;
			for (const { name } of items) {
				if (name.startsWith(`${prefix}.`))
					await call(`${kind}/%2F/${encodeURIComponent(name)}`, 'DELETE');
			}
		}
	} catch {
		// leave the broker as it is
	}
}, 30_000);

const { hostname: host, port, username, password } = new URL(AMQP_URL);
const options = { host, port: Number(port || 5672), username, password };
const open = (): RabbitmqConnection => rhea.connect(options);

/** Cuts the socket without a goodbye, the way a network failure does (rhea internals). */
const cut = (connection: RabbitmqConnection) =>
	(connection as unknown as { socket: { destroy(): void } }).socket.destroy();

for (const s of await conformanceScenarios({
	createDriver: () => rabbitmq({ connect: open, prefix }),
	leaseMs: 300
})) {
	(s.skip ? test.skip : test)(s.name, s.run, 30_000);
}

const subscription = (topic: string, group: string): Subscription => ({
	topic,
	group,
	maxInFlight: 10,
	leaseMs: 1000,
	deadLetterTopic: `${topic}.${group}.dlq`
});

test('the driver reconnects after the broker connection is closed under it', async () => {
	const connections: RabbitmqConnection[] = [];
	const errors: unknown[] = [];
	const driver = rabbitmq({
		prefix,
		onError: (error) => errors.push(error),
		connect: async () => {
			const connection = await open();
			connections.push(connection);
			return connection;
		}
	});
	const controller = new AbortController();
	const [topic, group] = [`reconnect.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const iterator = driver
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		const send = (id: string) =>
			driver.publish([{ id, topic, headers: {}, body: new Uint8Array([1]) }]);
		await send('before');
		const first = (await iterator.next()).value!;
		expect(first.id).toBe('before');
		// Left unsettled on purpose: the broker must give it back when the connection goes away.
		const closed = new Promise((resolve) => connections[0]!.on('connection_close', resolve));
		connections[0]!.close();
		await closed;
		await send('after');
		const seen = new Map<string, number>();
		while (seen.size < 2) {
			const next = (await iterator.next()).value!;
			seen.set(next.id, next.attempt);
			await next.ack();
		}
		expect(seen.get('after')).toBe(1);
		expect(seen.get('before')).toBe(2);
		expect(connections.length).toBe(2);
		expect(errors.map((e) => (e as Error).message)).toEqual([
			'The RabbitMQ connection was lost; the driver reopens it on next use'
		]);
		await expect(first.ack()).resolves.toBeUndefined();
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('a delivery that outlives the consumer timeout comes back with attempt + 1', async () => {
	const options = { connect: open, prefix, consumerTimeoutMs: 2000 };
	const [slow, other] = [rabbitmq(options), rabbitmq(options)];
	const controller = new AbortController();
	const [topic, group] = [`timeout.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await slow.ensure({ topics: [{ name: topic, groups: [group] }] });
		await slow.publish([{ id: 'm', topic, headers: {}, body: new Uint8Array() }]);
		const slowReader = slow
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		const otherReader = other
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		const held = (await slowReader.next()).value!;
		const started = Date.now();
		const again = (await otherReader.next()).value!;
		expect(again.attempt).toBe(2);
		expect(Date.now() - started).toBeGreaterThan(1500);
		// A late ack must not throw and must not remove the copy somebody else holds.
		await held.ack();
		await sleep(200);
		await again.release();
		const third = (await otherReader.next()).value!;
		expect(third.attempt).toBe(3);
		await third.ack();
	} finally {
		controller.abort();
		await Promise.all([slow.close(), other.close()]);
	}
});

/** A raw receiver on one queue: what is on the wire, as an AMQP 1.0 client sees it. */
const rawMessage = async (queue: string) => {
	const connection = rhea.connect(options);
	const receiver = connection.open_receiver({
		source: { address: `/queues/${encodeURIComponent(queue)}` }
	});
	try {
		return await new Promise<Message>((resolve) =>
			receiver.once('message', ({ message }) => resolve(message))
		);
	} finally {
		connection.close();
	}
};

test('headers follow the CloudEvents AMQP binding on the wire', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const [topic, group] = [`wire.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const headers = {
			'ce-specversion': '1.0',
			'ce-id': 'm1',
			'ce-type': 'order.placed',
			'content-type': 'application/json',
			traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
			'bk-x': 'Grüße'
		};
		await driver.publish([{ id: 'm1', topic, headers, body: new TextEncoder().encode('{}') }]);
		const message = await rawMessage(`${prefix}.${topic}:${group}`);
		expect(message.message_id).toBe('m1');
		expect(message.content_type).toBe('application/json');
		expect(message.durable).toBe(true);
		expect(message.application_properties).toEqual({
			cloudEvents_specversion: '1.0',
			cloudEvents_id: 'm1',
			cloudEvents_type: 'order.placed',
			traceparent: headers.traceparent,
			'bk-x': 'Grüße'
		});
		expect((message.body as { typecode: number }).typecode).toBe(0x75);
	} finally {
		await driver.close();
	}
});

test('a content-type the AMQP property cannot carry is rejected at publish', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	try {
		await expect(
			driver.publish([
				{
					id: 'x',
					topic: 't',
					headers: { 'content-type': 'text/plain; ü' },
					body: new Uint8Array()
				}
			])
		).rejects.toThrow('ASCII');
	} finally {
		await driver.close();
	}
});

test('a message the broker would refuse is rejected before it is sent', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const [topic, group] = [`size.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		// Within maxMessageBytes by the core's count, past the broker's limit once encoded.
		const headers = Object.fromEntries(Array.from({ length: 8000 }, (_, i) => [`h${i}`, 'v']));
		const body = new Uint8Array(driver.capabilities.maxMessageBytes - 8000 * 6);
		await expect(driver.publish([{ id: 'big', topic, headers, body }])).rejects.toThrow('limit');
		// The largest message the core lets through is stored.
		const largest = new Uint8Array(driver.capabilities.maxMessageBytes - 16);
		await driver.publish([{ id: 'max', topic, headers: { 'ce-id': 'max' }, body: largest }]);
		expect((await driver.stats!(topic, group)).waiting).toBe(1);
	} finally {
		await driver.close();
	}
}, 30_000);

test('acks sent right before an abort and close are not lost', async () => {
	// The consume loop must finish releasing its channel before close() cuts the connection,
	// or the broker can hand the acknowledged messages out again. A race, so a few rounds.
	for (let round = 0; round < 5; round++) {
		const [topic, group] = [`closeack.${crypto.randomUUID().slice(0, 8)}`, 'g'];
		const ids = Array.from({ length: 20 }, (_, i) => `m${i}`);
		const first = rabbitmq({ connect: open, prefix });
		await first.ensure({ topics: [{ name: topic, groups: [group] }] });
		await first.publish(ids.map((id) => ({ id, topic, headers: {}, body: new Uint8Array([1]) })));
		const controller = new AbortController();
		const iterator = first
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		const acked: string[] = [];
		for (let i = 0; i < 10; i++) {
			const delivery = (await iterator.next()).value!;
			await delivery.ack();
			acked.push(delivery.id);
		}
		// What the core does on shutdown: abort, end the iteration, close the driver.
		controller.abort();
		await iterator.return?.();
		await first.close();

		const second = rabbitmq({ connect: open, prefix });
		const again = new AbortController();
		const seen: string[] = [];
		const reading = (async () => {
			for await (const delivery of second.consume(subscription(topic, group), again.signal)) {
				seen.push(delivery.id);
				await delivery.ack();
			}
		})();
		const deadline = Date.now() + 5000;
		while (seen.length < ids.length - acked.length && Date.now() < deadline) await sleep(20);
		await sleep(200);
		again.abort();
		await reading;
		await second.close();
		expect(seen.filter((id) => acked.includes(id))).toEqual([]);
		expect(seen.sort()).toEqual(ids.filter((id) => !acked.includes(id)).sort());
	}
}, 60_000);

test('stats still count the next message as waiting after an ack, once the broker has pushed it', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const controller = new AbortController();
	const [topic, group] = [`stats.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const send = () =>
			driver.publish([{ id: crypto.randomUUID(), topic, headers: {}, body: new Uint8Array([1]) }]);
		await send();
		await send();
		const iterator = driver
			.consume({ ...subscription(topic, group), maxInFlight: 1 }, controller.signal)
			[Symbol.asyncIterator]();
		const first = (await iterator.next()).value!;
		await first.ack();
		// The broker hands the second message to the consumer's buffer; it must keep counting.
		for (let i = 0; i < 10; i++) {
			expect((await driver.stats!(topic, group)).waiting).toBe(1);
			await sleep(30);
		}
	} finally {
		controller.abort();
		await driver.close();
	}
});

/** Reads a group until it stays quiet and counts the copies of every message id. */
const countCopies = async (topic: string, group: string) => {
	const driver = rabbitmq({ connect: open, prefix });
	const controller = new AbortController();
	const copies = new Map<string, number>();
	let last = Date.now();
	const reading = (async () => {
		for await (const delivery of driver.consume(
			{ ...subscription(topic, group), maxInFlight: 100 },
			controller.signal
		)) {
			copies.set(delivery.id, (copies.get(delivery.id) ?? 0) + 1);
			last = Date.now();
			await delivery.ack();
		}
	})();
	while (Date.now() - last < 1000) await sleep(100);
	controller.abort();
	await reading;
	await driver.close();
	return copies;
};

for (const settle of ['retry', 'deadLetter'] as const) {
	test(`${settle} leaves exactly one copy when the connection dies at any moment`, async () => {
		// One disposition each: the broker applies it or gives the message back, never both. With
		// AMQP 0-9-1 the driver published a copy and then acked, and a cut in between left two.
		const connections: RabbitmqConnection[] = [];
		const driver = rabbitmq({
			prefix,
			connect: () => {
				const connection = open();
				connections.push(connection);
				return connection;
			}
		});
		const controller = new AbortController();
		const [topic, group] = [`kill.${crypto.randomUUID().slice(0, 8)}`, 'g'];
		const ids = Array.from({ length: 50 }, (_, i) => `m${i}`);
		let settled = 0;
		try {
			await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
			await driver.publish(
				ids.map((id) => ({ id, topic, headers: {}, body: new Uint8Array([1]) }))
			);
			const reading = (async () => {
				for await (const delivery of driver.consume(
					{ ...subscription(topic, group), maxInFlight: 20 },
					controller.signal
				)) {
					void (settle === 'retry' ? delivery.retry(0) : delivery.deadLetter({ 'x-n': '1' })).then(
						() => settled++
					);
				}
			})();
			for (let kill = 0; kill < 30; kill++) {
				while (connections.length <= kill) await sleep(5);
				await sleep(5 + Math.random() * 40);
				cut(connections.at(-1)!);
			}
			controller.abort();
			await reading;
		} finally {
			controller.abort();
			await driver.close();
		}
		expect(settled).toBeGreaterThan(settle === 'retry' ? 100 : 20);
		expect(connections.length).toBeGreaterThanOrEqual(30);
		const [where, other] =
			settle === 'retry'
				? [await countCopies(topic, group), await countCopies(`${topic}.g.dlq`, 'dlq')]
				: [await countCopies(`${topic}.g.dlq`, 'dlq'), await countCopies(topic, group)];
		expect([...where.keys()].sort()).toEqual([...ids].sort());
		expect([...where.values()].filter((n) => n > 1)).toEqual([]);
		expect(other.size).toBe(0);
	}, 60_000);
}

test('a dead letter keeps body and headers, gets the extra ones, and starts at attempt 1', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const controller = new AbortController();
	const [topic, group] = [`dlq.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	const dead = `${topic}.${group}.dlq`;
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const headers = { 'ce-id': 'm', 'content-type': 'application/json', 'x-unicode': 'Grüße 🚀' };
		await driver.publish([{ id: 'm', topic, headers, body: new Uint8Array([1, 2]) }]);
		const source = driver
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		for (const attempt of [1, 2, 3]) {
			const delivery = (await source.next()).value!;
			expect(delivery.attempt).toBe(attempt);
			await (attempt === 1
				? delivery.release()
				: attempt === 2
					? delivery.retry(10)
					: delivery.deadLetter({
							'bk-dead-letter-reason': 'boom',
							'x-unicode': 'override',
							'x-empty': ''
						}));
		}
		const reader = driver
			.consume({ ...subscription(dead, 'dlq'), deadLetterTopic: dead }, controller.signal)
			[Symbol.asyncIterator]();
		const first = (await reader.next()).value!;
		expect(first.attempt).toBe(1);
		expect(first.body).toEqual(new Uint8Array([1, 2]));
		expect(first.headers).toEqual({
			...headers,
			'bk-dead-letter-reason': 'boom',
			'x-unicode': 'override',
			'x-empty': ''
		});
		await first.release();
		const second = (await reader.next()).value!;
		expect(second.attempt).toBe(2);
		await second.ack();
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('known: after a lost connection in the group, the first dead-letter delivery overcounts', async () => {
	// The broker counts a delivery lost with its connection as failed (`x-delivery-count`), carries
	// that count into the dead-letter queue and reports it there as `x-acquired-count` until the
	// message is first returned (RabbitMQ 4.4, rabbit_fifo_client). Documented on the driver page; if
	// this starts failing, the broker fixed it.
	const connections: RabbitmqConnection[] = [];
	const driver = rabbitmq({
		prefix,
		connect: () => {
			const connection = open();
			connections.push(connection);
			return connection;
		}
	});
	const controller = new AbortController();
	const [topic, group] = [`dlqcut.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	const dead = `${topic}.${group}.dlq`;
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		await driver.publish([{ id: 'm', topic, headers: {}, body: new Uint8Array([1]) }]);
		const source = driver
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		expect((await source.next()).value!.attempt).toBe(1);
		cut(connections.at(-1)!);
		const again = (await source.next()).value!;
		expect(again.attempt).toBe(2);
		await again.deadLetter({});
		const reader = driver
			.consume({ ...subscription(dead, 'dlq'), deadLetterTopic: dead }, controller.signal)
			[Symbol.asyncIterator]();
		const first = (await reader.next()).value!;
		expect(first.attempt).toBe(2);
		await first.release();
		expect((await reader.next()).value!.attempt).toBe(2);
	} finally {
		controller.abort();
		await driver.close();
	}
});

/** The first step of a consumer, the way a test looks at it. */
const firstOf = (driver: Driver, sub: Subscription, signal: AbortSignal) =>
	driver.consume(sub, signal)[Symbol.asyncIterator]().next();

// --- misuse, missing topology and failures the driver has to survive -----------------------------

const unique = () => crypto.randomUUID().slice(0, 8);
const bytes = new Uint8Array([1]);
const oneTopic = { topics: [{ name: 'one', groups: ['g'] }] };
const DAY = 24 * 60 * 60 * 1000;

test('options are validated when the driver is created', () => {
	expect(() => rabbitmq({ connect: open, prefix: 'Bad Prefix' })).toThrow(TypeError);
	expect(() => rabbitmq({ connect: open, prefix: 'Bad Prefix' })).toThrow('Invalid prefix');
	expect(() => rabbitmq({ connect: open, prefix: 'a'.repeat(33) })).toThrow('Invalid prefix');
	expect(() => rabbitmq({ connect: open, consumerTimeoutMs: 999 })).toThrow(RangeError);
	expect(() => rabbitmq({ connect: open, consumerTimeoutMs: 1500.5 })).toThrow('at least 1000');
	expect(() => rabbitmq({ connect: open, prefetch: 0 })).toThrow('prefetch');
	expect(() => rabbitmq({ connect: open, prefetch: 2.5 })).toThrow(RangeError);
});

test('prefetch buffers past maxInFlight, hands out maxInFlight, counts the rest as waiting and gives it back on abort', async () => {
	const driver = rabbitmq({ connect: open, prefix, prefetch: 10 });
	const controller = new AbortController();
	const [topic, group] = [`prefetch.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const ids = Array.from({ length: 12 }, () => crypto.randomUUID());
		await driver.publish(ids.map((id) => ({ id, topic, headers: {}, body: new Uint8Array([1]) })));
		const handed: string[] = [];
		const reading = (async () => {
			for await (const delivery of driver.consume(
				{ ...subscription(topic, group), maxInFlight: 2 },
				controller.signal
			)) {
				handed.push(delivery.id); // never settled
			}
		})();
		await sleep(500);
		expect(handed).toHaveLength(2);
		// 2 left in the queue (credit 10), 8 pushed into this process and not handed out.
		expect((await driver.stats!(topic, group)).waiting).toBe(10);
		controller.abort();
		await reading;
		const copies = await countCopies(topic, group);
		expect([...copies.keys()].sort()).toEqual([...ids].sort());
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('a message buffered for half the consumer timeout is given back instead of handed out late', async () => {
	const driver = rabbitmq({ connect: open, prefix, prefetch: 2, consumerTimeoutMs: 2000 });
	const controller = new AbortController();
	const [topic, group] = [`timeout.${crypto.randomUUID().slice(0, 8)}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const send = (id: string) =>
			driver.publish([{ id, topic, headers: {}, body: new Uint8Array([1]) }]);
		await send('first');
		await send('second');
		const iterator = driver
			.consume({ ...subscription(topic, group), maxInFlight: 1 }, controller.signal)
			[Symbol.asyncIterator]();
		const first = (await iterator.next()).value!;
		expect(first.id).toBe('first');
		// "second" waits in the buffer past half the timeout, then comes back from the queue.
		await sleep(1200);
		await first.ack();
		const second = (await iterator.next()).value!;
		expect([second.id, second.attempt]).toEqual(['second', 2]);
		await second.ack();
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('a delay above the limit is refused on publish and on retry', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const controller = new AbortController();
	const [topic, group] = [`delay.${unique()}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		await expect(
			driver.publish([
				{ id: 'late', topic, headers: {}, body: bytes, notBefore: Date.now() + 400 * DAY }
			])
		).rejects.toThrow(RangeError);
		await expect(
			driver.publish([
				{ id: 'late', topic, headers: {}, body: bytes, notBefore: Date.now() + 400 * DAY }
			])
		).rejects.toThrow('above the limit');
		await driver.publish([{ id: 'now', topic, headers: {}, body: bytes }]);
		const delivery = (await firstOf(driver, subscription(topic, group), controller.signal)).value!;
		await expect(delivery.retry(400 * DAY)).rejects.toThrow(RangeError);
		// The refused retry left the delivery unsettled: it can still be acknowledged.
		await delivery.ack();
		expect((await driver.stats!(topic, group)).waiting).toBe(0);
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('consume refuses a dead-letter topic the queue was not declared with', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	try {
		const wrong = { ...subscription('t', 'g'), deadLetterTopic: 'somewhere.else' };
		const read = firstOf(driver, wrong, new AbortController().signal);
		await expect(read).rejects.toThrow(TypeError);
		await expect(firstOf(driver, wrong, new AbortController().signal)).rejects.toThrow(
			'dead-letters to "t.g.dlq" only, not "somewhere.else"'
		);
	} finally {
		await driver.close();
	}
});

test('consume on a group that was never ensured fails with a pointer to ensure()', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	try {
		const read = firstOf(
			driver,
			subscription(`nogroup.${unique()}`, 'g'),
			new AbortController().signal
		);
		await expect(read).rejects.toThrow(
			/Group "g" of topic "nogroup\.\w+" does not exist: call ensure\(\)/
		);
	} finally {
		await driver.close();
	}
});

test('publish to a topic that was never ensured fails with a pointer to ensure()', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const topic = `noexchange.${unique()}`;
	try {
		const error = await driver
			.publish([{ id: 'x', topic, headers: {}, body: bytes }])
			.catch((e: Error) => e);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).toContain(`Exchange "${prefix}.${topic}" does not exist`);
		expect((error as Error).message).toContain('call ensure()');
		expect(((error as Error).cause as Error).message).toContain('not-found');
		// The failed publish did not poison the driver.
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await driver.publish([{ id: 'y', topic, headers: {}, body: bytes }]);
	} finally {
		await driver.close();
	}
});

test('stats on a missing queue reports the management status', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	try {
		const error = (await driver.stats!(`nostats.${unique()}`, 'g').catch(
			(e: Error) => e
		)) as Error & {
			status?: number;
		};
		expect(error.message).toMatch(/RabbitMQ GET \/queues\/.*: 404/);
		expect(error.status).toBe(404);
	} finally {
		await driver.close();
	}
});

test('a closed driver refuses every call', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	await driver.ensure({ topics: [] });
	await driver.close();
	await expect(driver.ensure({ topics: [{ name: 't', groups: ['g'] }] })).rejects.toThrow('closed');
	await expect(driver.publish([{ id: 'x', topic: 't', headers: {}, body: bytes }])).rejects.toThrow(
		'closed'
	);
	await expect(driver.stats!('t', 'g')).rejects.toThrow('closed');
	// Consuming from a closed driver just ends.
	expect((await firstOf(driver, subscription('t', 'g'), new AbortController().signal)).done).toBe(
		true
	);
});

test('the connection that fails to open is reported, and the next call opens a new one', async () => {
	let calls = 0;
	const driver = rabbitmq({
		prefix,
		connect: () => {
			if (++calls === 1) throw new Error('connect boom');
			return open();
		}
	});
	try {
		await expect(driver.ensure(oneTopic)).rejects.toThrow('connect boom');
		await driver.ensure(oneTopic);
		expect(calls).toBe(2);
	} finally {
		await driver.close();
	}
});

test('a send or declaration the broker never answers fails after publishTimeoutMs', async () => {
	// A proxy that stops passing the broker's frames on: the message arrives, its confirmation does
	// not, as under a resource alarm.
	let mute = false;
	// What the client sent before the broker side was connected waits in `early`.
	type Pipe = { upstream?: { write(data: Uint8Array): unknown; end(): void }; early: Uint8Array[] };
	const { hostname, port } = new URL(AMQP_URL);
	const proxy = listen<Pipe>({
		hostname: '127.0.0.1',
		port: 0,
		socket: {
			async open(client) {
				client.data = { early: [] };
				const upstream = await connect({
					hostname,
					port: Number(port || 5672),
					socket: {
						data: (_, data) => void (mute || client.write(data)),
						close: () => void client.end()
					}
				});
				for (const data of client.data.early) upstream.write(data);
				client.data.upstream = upstream;
			},
			data: (client, data) =>
				void (client.data.upstream
					? client.data.upstream.write(data)
					: client.data.early.push(new Uint8Array(data))),
			close: (client) => client.data.upstream?.end()
		}
	});
	const { username, password } = new URL(AMQP_URL);
	const driver = rabbitmq({
		prefix,
		connect: () => rhea.connect({ host: '127.0.0.1', port: proxy.port, username, password }),
		publishTimeoutMs: 500,
		onError: () => {}
	});
	const topic = `timeout.${crypto.randomUUID().slice(0, 8)}`;
	try {
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const message = { id: 'm', topic, headers: {}, body: new Uint8Array([1]) };
		await driver.publish([message]);
		mute = true;
		const started = performance.now();
		await expect(driver.publish([message])).rejects.toThrow(
			'RabbitMQ did not confirm the message within 500 ms'
		);
		expect(performance.now() - started).toBeLessThan(2000);
		// The declarations of ensure are messages to the management node, held back the same way.
		await expect(
			driver.ensure({ topics: [{ name: `${topic}.b`, groups: ['g'] }] })
		).rejects.toThrow('within 500 ms (a resource alarm on the broker?)');
	} finally {
		await driver.close();
		proxy.stop(true);
	}
});

test('a connection refused by the socket rejects instead of hanging', async () => {
	// A port that was open a moment ago and is not any more.
	const probe = listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
	const refused = probe.port;
	probe.stop(true);
	const driver = rabbitmq({
		prefix,
		connect: () => rhea.connect({ host: '127.0.0.1', port: refused })
	});
	try {
		await expect(driver.ensure(oneTopic)).rejects.toThrow('Could not open the RabbitMQ connection');
	} finally {
		await driver.close();
	}
});

test('a broker that accepts the socket and never answers is given up on after the connect timeout', async () => {
	const silent = listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
	const driver = rabbitmq({
		prefix,
		connect: () => rhea.connect({ host: '127.0.0.1', port: silent.port })
	});
	try {
		await expect(driver.ensure(oneTopic)).rejects.toThrow('did not open within 10000 ms');
	} finally {
		await driver.close();
		silent.stop(true);
	}
}, 30_000);

test('closing the driver while it is still connecting ends the pending call', async () => {
	const driver = rabbitmq({
		prefix,
		connect: async () => {
			await sleep(200);
			return open();
		}
	});
	const pending = driver.ensure(oneTopic);
	const outcome = pending.then(
		() => undefined,
		(error: Error) => error
	);
	await driver.close();
	expect((await outcome)?.message).toContain('closed');
});

test('consume keeps retrying while the connection cannot be opened, and reports each failure', async () => {
	const setup = rabbitmq({ connect: open, prefix });
	let calls = 0;
	const errors: unknown[] = [];
	const driver = rabbitmq({
		prefix,
		connect: () => {
			if (++calls <= 2) throw new Error('not yet');
			return open();
		},
		onError: (error) => errors.push(error)
	});
	const controller = new AbortController();
	const [topic, group] = [`retry.${unique()}`, 'g'];
	try {
		await setup.ensure({ topics: [{ name: topic, groups: [group] }] });
		await setup.publish([{ id: 'm', topic, headers: {}, body: bytes }]);
		// The first two connections fail inside consume: it backs off and opens a third.
		const delivery = (await firstOf(driver, subscription(topic, group), controller.signal)).value!;
		expect(delivery.id).toBe('m');
		expect(calls).toBe(3);
		expect(errors.map((e) => (e as Error).message)).toEqual(['not yet', 'not yet']);
		await delivery.ack();
	} finally {
		controller.abort();
		await Promise.all([driver.close(), setup.close()]);
	}
});

test('a consumer started before the broker is reachable waits and then delivers', async () => {
	let up = false;
	const driver = rabbitmq({
		prefix,
		connect: () => {
			if (!up) throw new Error('broker down');
			return open();
		},
		// Each failed attempt is reported; the test before checks that.
		onError: () => {}
	});
	const controller = new AbortController();
	const [topic, group] = [`late.${unique()}`, 'g'];
	const setup = rabbitmq({ connect: open, prefix });
	try {
		await setup.ensure({ topics: [{ name: topic, groups: [group] }] });
		await setup.publish([{ id: 'm', topic, headers: {}, body: bytes }]);
		const next = firstOf(driver, subscription(topic, group), controller.signal);
		await sleep(350);
		up = true;
		const delivery = (await next).value!;
		expect(delivery.id).toBe('m');
		await delivery.ack();
	} finally {
		controller.abort();
		await Promise.all([driver.close(), setup.close()]);
	}
});

test('a CloudEvents time sent as a number of epoch ms is read as that moment', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const controller = new AbortController();
	const [topic, group] = [`time.${unique()}`, 'g'];
	const connection = rhea.connect(options);
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const sender = connection.open_sender({
			target: { address: `/queues/${encodeURIComponent(`${prefix}.${topic}:${group}`)}` }
		});
		const accepted = new Promise<void>((resolve) => sender.once('accepted', () => resolve()));
		const ms = Date.UTC(2026, 10, 28, 10, 0, 0);
		sender.send({
			message_id: 't',
			application_properties: { cloudEvents_time: ms },
			body: rhea.message.data_section(Buffer.from('{}'))
		} as Message);
		await accepted;
		// Out of Date's range: read as a header the core rejects, not an error that stops the consumer.
		const second = new Promise<void>((resolve) => sender.once('accepted', () => resolve()));
		sender.send({
			message_id: 'far',
			application_properties: { cloudEvents_time: rhea.types.wrap_timestamp(9e15) },
			body: rhea.message.data_section(Buffer.from('{}'))
		} as Message);
		await second;
		const iterator = driver
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		const delivery = (await iterator.next()).value!;
		expect(delivery.headers['ce-time']).toBe(new Date(ms).toISOString());
		await delivery.ack();
		const far = (await iterator.next()).value!;
		expect(far.headers['ce-time']).toBe('Invalid Date');
		await far.ack();
	} finally {
		connection.close();
		controller.abort();
		await driver.close();
	}
});

test('bodies other clients send as AMQP values or several data sections are read as bytes', async () => {
	const driver = rabbitmq({ connect: open, prefix });
	const controller = new AbortController();
	const [topic, group] = [`bodies.${unique()}`, 'g'];
	const connection = rhea.connect(options);
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const sender = connection.open_sender({
			target: { address: `/queues/${encodeURIComponent(`${prefix}.${topic}:${group}`)}` }
		});
		const text = (data: Uint8Array) => new TextDecoder().decode(data);
		const bodies: Record<string, unknown> = {
			string: 'plain text',
			object: { a: 1 },
			sections: rhea.message.data_sections([Buffer.from('ab'), Buffer.from('cd')]),
			none: null
		};
		const accepted = new Promise<void>((resolve) => {
			let left = Object.keys(bodies).length;
			sender.on('accepted', () => --left === 0 && resolve());
		});
		for (const [id, body] of Object.entries(bodies)) {
			sender.send({ message_id: id, body } as Message);
		}
		await accepted;
		const seen = new Map<string, string>();
		const iterator = driver
			.consume(subscription(topic, group), controller.signal)
			[Symbol.asyncIterator]();
		while (seen.size < 4) {
			const delivery = (await iterator.next()).value!;
			seen.set(delivery.id, text(delivery.body));
			await delivery.ack();
		}
		expect(Object.fromEntries(seen)).toEqual({
			string: 'plain text',
			object: '{"a":1}',
			sections: 'abcd',
			none: ''
		});
	} finally {
		connection.close();
		controller.abort();
		await driver.close();
	}
});

/**
 * A connection whose publisher link reports every message as rejected without a reason, the way a
 * broker refusing a message would. A real broker refuses nothing this driver sends, so this one is
 * a hand-written fake over a real connection (only the publisher's `send` is tampered with).
 */
const refusing = (connection: RabbitmqConnection): RabbitmqConnection => {
	type Any = any;
	const real = connection as Any;
	return {
		on: (event: string, listener: Any) => real.on(event, listener),
		is_open: () => real.is_open(),
		close: () => real.close(),
		set_reconnect: (reconnect: boolean) => real.set_reconnect?.(reconnect),
		container: real.container,
		create_session: () => {
			const session = real.create_session();
			return {
				begin: () => session.begin(),
				close: () => session.close(),
				on: (event: string, listener: Any) => session.on(event, listener),
				get error() {
					return session.error;
				},
				open_receiver: (o: Any) => session.open_receiver(o),
				open_sender: (o: Any) => {
					const sender = session.open_sender(o);
					if (o.target?.address) return sender;
					const listeners: Record<string, Any> = {};
					return {
						on: (event: string, listener: Any) => {
							listeners[event] = listener;
							return sender.on(event, listener);
						},
						close: () => sender.close(),
						get error() {
							return sender.error;
						},
						send: (message: Any) => {
							const delivery = sender.send(message);
							queueMicrotask(() => listeners.rejected?.({ delivery }));
							return delivery;
						}
					};
				}
			};
		}
	} as unknown as RabbitmqConnection;
};

test('a message the broker rejects fails the publish with the reason', async () => {
	const driver = rabbitmq({ prefix, connect: async () => refusing(await open()) });
	const [topic, group] = [`reject.${unique()}`, 'g'];
	try {
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		await expect(driver.publish([{ id: 'x', topic, headers: {}, body: bytes }])).rejects.toThrow(
			'the broker refused the message'
		);
	} finally {
		await driver.close();
	}
});

test('ending the iteration without aborting stops taking messages', async () => {
	const [first, second] = [
		rabbitmq({ connect: open, prefix }),
		rabbitmq({ connect: open, prefix })
	];
	const topic = `stop.${unique()}`;
	try {
		await first.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await first.publish([{ id: 'a', topic, headers: {}, body: bytes }]);
		const reader = first
			.consume(subscription(topic, 'g'), new AbortController().signal)
			[Symbol.asyncIterator]();
		const got = await reader.next();
		if (!got.done) await got.value.ack();
		// `for await` with `break` does this; the signal is never aborted.
		await reader.return?.();

		await first.publish([{ id: 'b', topic, headers: {}, body: bytes }]);
		const controller = new AbortController();
		const next = second
			.consume(subscription(topic, 'g'), controller.signal)
			[Symbol.asyncIterator]()
			.next();
		const result = await Promise.race([next, sleep(3000).then(() => 'timeout' as const)]);
		expect(result).not.toBe('timeout');
		if (result !== 'timeout' && !result.done) {
			expect(result.value.id).toBe('b');
			await result.value.ack();
		}
		controller.abort();
	} finally {
		await Promise.all([first.close(), second.close()]);
	}
}, 15_000);
