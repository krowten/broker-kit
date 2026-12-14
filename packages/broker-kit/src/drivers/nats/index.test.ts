import type { NatsConnection } from '@nats-io/transport-node';

import type { Driver, OutboundMessage, Subscription } from '../../driver.ts';

import { sleep } from 'bun';
import { afterAll, describe, expect, test } from 'bun:test';
import { connect } from '@nats-io/transport-node';

import { conformanceScenarios } from '../../conformance/index.ts';
import { nats } from './index.ts';

const { NATS_URL = 'nats://localhost:4222' } = process.env;

/** Every topic of one run shares this prefix, so one sweep removes the streams the tests created. */
const prefix = `bkt${crypto.randomUUID().replaceAll('-', '').slice(0, 8)}`;
const connections: NatsConnection[] = [];

async function createDriver() {
	const connection = await connect({ servers: NATS_URL });
	connections.push(connection);
	return nats({ connection, prefix });
}

afterAll(async () => {
	const { jetstreamManager } = await import('@nats-io/jetstream');
	const connection = await connect({ servers: NATS_URL });
	const jsm = await jetstreamManager(connection);
	for await (const stream of jsm.streams.list()) {
		if (stream.config.name.startsWith(`${prefix}_`)) await jsm.streams.delete(stream.config.name);
	}
	await connection.close();
	await Promise.all(connections.map((c) => (c.isClosed() ? undefined : c.close())));
});

describe('nats driver conformance', async () => {
	for (const s of await conformanceScenarios({ createDriver })) {
		(s.skip ? test.skip : test)(s.name, s.run, 30_000);
	}
});

describe('nats driver specifics', () => {
	test('long topic and group names map to valid stream names', async () => {
		const driver = await createDriver();
		const topic = `${'a.b_c-'.repeat(16)}x`.slice(0, 100);
		const group = `${'g-h_i'.repeat(20)}`.slice(0, 100);
		await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
		const body = new TextEncoder().encode('x');
		await driver.publish([{ id: 'one', topic, headers: { 'ce-id': 'one' }, body }]);
		const controller = new AbortController();
		const iterator = driver
			.consume(
				{ topic, group, maxInFlight: 1, leaseMs: 5000, deadLetterTopic: `${topic}.${group}.dlq` },
				controller.signal
			)
			[Symbol.asyncIterator]();
		const got = await iterator.next();
		expect(got.done).toBe(false);
		if (!got.done) {
			expect(got.value.id).toBe('one');
			await got.value.ack();
		}
		controller.abort();
		await driver.close();
	});

	test('a dedupKey never collides with a message id', async () => {
		const driver = await createDriver();
		const topic = `dedup.${crypto.randomUUID().replaceAll('-', '')}`;
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const body = new Uint8Array(0);
		await driver.publish([
			{ id: 'same', topic, headers: { 'ce-id': 'same' }, body },
			{ id: 'other', topic, headers: { 'ce-id': 'other' }, body, dedupKey: 'same' }
		]);
		const controller = new AbortController();
		const iterator = driver
			.consume(
				{ topic, group: 'g', maxInFlight: 5, leaseMs: 5000, deadLetterTopic: `${topic}.g.dlq` },
				controller.signal
			)
			[Symbol.asyncIterator]();
		const ids = [(await iterator.next()).value?.id, (await iterator.next()).value?.id];
		expect(ids.sort()).toEqual(['other', 'same']);
		controller.abort();
		await driver.close();
	});

	test('messages on the wire follow the CloudEvents NATS binding, both ways', async () => {
		const driver = await createDriver();
		const topic = `wire.${crypto.randomUUID().slice(0, 8)}`;
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const { address: subject } = await driver.describe!(topic);
		const raw = await connect({ servers: NATS_URL });
		connections.push(raw);
		const { jetstream } = await import('@nats-io/jetstream');
		const { headers: natsHeaders } = await import('@nats-io/transport-node');

		// What the driver writes: the content type as an attribute, attribute values percent-encoded.
		const seen = raw.subscribe(subject, { max: 1 });
		await driver.publish([
			{
				id: 'one',
				topic,
				headers: {
					'ce-id': 'one',
					'content-type': 'application/json',
					'ce-subject': 'Grüße "x" 100%'
				},
				body: new TextEncoder().encode('{}')
			}
		]);
		for await (const msg of seen) {
			expect(msg.headers?.get('ce-datacontenttype')).toBe('application/json');
			expect(msg.headers?.has('content-type')).toBe(false);
			expect(msg.headers?.get('ce-subject')).toBe('Gr%C3%BC%C3%9Fe%20%22x%22%20100%25');
		}

		// What an outside publisher following the binding sends reads back as the core expects.
		const outside = natsHeaders();
		outside.set('ce-id', 'two');
		outside.set('ce-datacontenttype', 'application/json');
		outside.set('ce-subject', 'caf%C3%A9 %22quoted%22');
		await jetstream(raw).publish(subject, new TextEncoder().encode('{}'), { headers: outside });

		const controller = new AbortController();
		const reader = driver
			.consume(
				{ topic, group: 'g', maxInFlight: 2, leaseMs: 5000, deadLetterTopic: `${topic}.g.dlq` },
				controller.signal
			)
			[Symbol.asyncIterator]();
		const received = [(await reader.next()).value!, (await reader.next()).value!];
		const two = received.find((d) => d.id === 'two')!;
		expect(two.headers['content-type']).toBe('application/json');
		expect(two.headers['ce-datacontenttype']).toBeUndefined();
		expect(two.headers['ce-subject']).toBe('café "quoted"');
		for (const d of received) await d.ack();
		controller.abort();
		await driver.close();
	});

	test('reserved headers are rejected', async () => {
		const driver = await createDriver();
		const topic = `reserved.${crypto.randomUUID().replaceAll('-', '')}`;
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await expect(
			driver.publish([
				{
					id: 'x',
					topic,
					headers: { 'ce-id': 'x', 'nats-msg-id': 'boom' },
					body: new Uint8Array(0)
				}
			])
		).rejects.toThrow('reserved');
		await driver.close();
	});

	const consume = (driver: Driver, sub: Subscription, signal: AbortSignal) =>
		driver.consume(sub, signal)[Symbol.asyncIterator]();
	const topicName = (label: string) => `${label}.${crypto.randomUUID().replaceAll('-', '')}`;
	const sub = (topic: string, over: Partial<Subscription> = {}): Subscription => ({
		topic,
		group: 'g',
		maxInFlight: 5,
		leaseMs: 5000,
		deadLetterTopic: `${topic}.g.dlq`,
		...over
	});
	const msg = (
		topic: string,
		id: string,
		over: Partial<OutboundMessage> = {}
	): OutboundMessage => ({
		id,
		topic,
		headers: { 'ce-id': id },
		body: new Uint8Array(0),
		...over
	});

	test('a lost connection reaches the driver onError', async () => {
		const connection = await connect({ servers: NATS_URL });
		connections.push(connection);
		const errors: unknown[] = [];
		const driver = nats({ connection, prefix, onError: (error) => errors.push(error) });
		await connection.reconnect();
		for (let i = 0; i < 100 && !errors.length; i++) await sleep(20);
		expect(String(errors[0])).toContain('The NATS connection to');
		await driver.close();
	});

	test('invalid prefix and replicas are rejected when the driver is created', async () => {
		const connection = await connect({ servers: NATS_URL });
		connections.push(connection);
		expect(() => nats({ connection, prefix: 'bad.prefix' })).toThrow(/Invalid prefix/);
		expect(() => nats({ connection, replicas: 0 })).toThrow(/replicas/);
		expect(() => nats({ connection, replicas: 6 })).toThrow(/replicas/);
		expect(() => nats({ connection, replicas: 1.5 })).toThrow(/replicas/);
	});

	test('a server older than 2.12 is rejected on first use', async () => {
		const old = nats({ connection: { info: { version: '2.11.9' } } as NatsConnection });
		await expect(old.ensure({ topics: [{ name: 'a', groups: ['g'] }] })).rejects.toThrow(
			/2\.12\.0 or newer.*2\.11\.9/
		);
		const unknown = nats({ connection: {} as NatsConnection });
		await expect(unknown.ensure({ topics: [{ name: 'a', groups: ['g'] }] })).rejects.toThrow(
			/unknown version/
		);
	});

	test('drivers racing to create the same topic all succeed', async () => {
		const topic = topicName('race');
		const drivers = await Promise.all(Array.from({ length: 6 }, () => createDriver()));
		await Promise.all(drivers.map((d) => d.ensure({ topics: [{ name: topic, groups: ['g'] }] })));
		expect(await drivers[0]!.stats!(topic, 'g')).toEqual({ waiting: 0, inFlight: 0, delayed: 0 });
	});

	test('ensure applies a changed dedupWindowMs to an existing stream', async () => {
		const { jetstreamManager } = await import('@nats-io/jetstream');
		const topic = topicName('window');
		const connection = await connect({ servers: NATS_URL });
		connections.push(connection);
		await nats({ connection, prefix, dedupWindowMs: 2000 }).ensure({
			topics: [{ name: topic, groups: ['g'] }]
		});
		await nats({ connection, prefix, dedupWindowMs: 60_000 }).ensure({
			topics: [{ name: topic, groups: ['g'] }]
		});
		const jsm = await jetstreamManager(connection);
		const stream = (await Array.fromAsync(jsm.streams.list())).find((s) =>
			s.config.name.startsWith(`${prefix}_window`)
		);
		expect(stream?.config.duplicate_window).toBe(60_000 * 1_000_000);
	});

	test('a body above the server limit is rejected', async () => {
		const driver = await createDriver();
		const topic = topicName('big');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const body = new Uint8Array(driver.capabilities.maxMessageBytes + 1);
		await expect(driver.publish([msg(topic, 'big', { body })])).rejects.toThrow(
			/bytes, the limit is/
		);
	});

	test('notBefore more than 7 days away is rejected', async () => {
		const driver = await createDriver();
		const topic = topicName('far');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const notBefore = Date.now() + 8 * 24 * 3_600_000;
		await expect(driver.publish([msg(topic, 'far', { notBefore })])).rejects.toThrow(
			/notBefore.*limit/
		);
	});

	test('publishing to a topic that was never ensured names ensure()', async () => {
		const driver = await createDriver();
		await expect(driver.publish([msg(topicName('missing'), 'm')])).rejects.toThrow(/ensure\(\)/);
	});

	test('consume rejects invalid maxInFlight and a lease above the limit', async () => {
		const driver = await createDriver();
		const topic = topicName('opts');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const signal = new AbortController().signal;
		await expect(consume(driver, sub(topic, { maxInFlight: 0 }), signal).next()).rejects.toThrow(
			/maxInFlight/
		);
		await expect(consume(driver, sub(topic, { maxInFlight: 1.5 }), signal).next()).rejects.toThrow(
			/maxInFlight/
		);
		await expect(
			consume(driver, sub(topic, { leaseMs: 13 * 3_600_000 }), signal).next()
		).rejects.toThrow(/leaseMs.*limit/);
	});

	test('consume on a group that does not exist asks for ensure()', async () => {
		const driver = await createDriver();
		const topic = topicName('nogroup');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await expect(
			consume(driver, sub(topic, { group: 'other' }), new AbortController().signal).next()
		).rejects.toThrow(/does not exist: call ensure\(\)/);
		await expect(
			consume(driver, sub(topicName('notopic')), new AbortController().signal).next()
		).rejects.toThrow(/ensure\(\)/);
	});

	test('a retry delay above 7 days is rejected and the delivery stays usable', async () => {
		const driver = await createDriver();
		const topic = topicName('retrylimit');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await driver.publish([msg(topic, 'r')]);
		const controller = new AbortController();
		const got = await consume(driver, sub(topic), controller.signal).next();
		if (got.done) throw new Error('expected a delivery');
		await expect(got.value.retry(8 * 24 * 3_600_000)).rejects.toThrow(/retry delay.*limit/);
		await got.value.ack();
		controller.abort();
		await driver.close();
	});

	test('messages another client sent with one ce-id, or an empty one, each get their letter', async () => {
		const driver = await createDriver();
		const topic = topicName('sameid');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const { address: subject } = await driver.describe!(topic);
		const raw = await connect({ servers: NATS_URL });
		connections.push(raw);
		const { jetstream } = await import('@nats-io/jetstream');
		const { headers: natsHeaders } = await import('@nats-io/transport-node');
		for (const id of ['same', 'same', '']) {
			const h = natsHeaders();
			h.set('ce-id', id);
			await jetstream(raw).publish(subject, new TextEncoder().encode('{}'), { headers: h });
		}
		const controller = new AbortController();
		const iterator = consume(driver, sub(topic), controller.signal);
		const taken = [];
		for (let i = 0; i < 3; i++) taken.push((await iterator.next()).value!);
		// An empty ce-id is no id: the stream position stands in for it.
		expect(taken.map((d) => d.id).filter((id) => id !== 'same')).toEqual([
			expect.stringMatching(/:\d+$/)
		]);
		for (const d of taken) await d.deadLetter({});
		controller.abort();
		const letters = new AbortController();
		const dlq = consume(driver, sub(`${topic}.g.dlq`, { group: 'dlq' }), letters.signal);
		for (let i = 0; i < 3; i++) await (await dlq.next()).value!.ack();
		letters.abort();
		await driver.close();
	});

	test('a header name nats.js cannot parse leaves the message without headers', async () => {
		const driver = await createDriver();
		const topic = topicName('badheader');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const { address: subject } = await driver.describe!(topic);
		// nats.js refuses to write such a name, so the message goes out on a raw connection.
		const { hostname, port } = new URL(NATS_URL);
		const header = 'NATS/1.0\r\nbad name: x\r\nce-id: raw\r\n\r\n';
		const frame =
			'CONNECT {"verbose":false,"headers":true}\r\n' +
			`HPUB ${subject} ${header.length} ${header.length + 2}\r\n${header}{}\r\nPING\r\n`;
		const { connect: tcp } = await import('node:net');
		await new Promise<void>((resolve, reject) => {
			const socket = tcp(Number(port), hostname, () => socket.write(frame));
			socket.on('data', (data) => {
				if (data.toString().includes('PONG')) {
					socket.end();
					resolve();
				}
			});
			socket.on('error', reject);
		});
		const controller = new AbortController();
		const iterator = consume(driver, sub(topic), controller.signal);
		const delivery = (await iterator.next()).value!;
		expect(delivery.headers).toEqual({});
		expect(delivery.id).toMatch(/:\d+$/);
		await delivery.ack();
		controller.abort();
		await driver.close();
	});

	test('a message close to max_payload is dead-lettered without the error text that does not fit', async () => {
		const driver = await createDriver();
		const topic = topicName('full');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		// Fills max_payload but for a few hundred bytes, like a client that knows nothing of the headroom.
		const body = new Uint8Array(driver.capabilities.maxMessageBytes - 600);
		await driver.publish([msg(topic, 'big', { body })]);
		const controller = new AbortController();
		const delivery = (await consume(driver, sub(topic), controller.signal).next()).value!;
		await delivery.deadLetter({
			'bk-dead-letter-reason': 'max-attempts',
			'bk-dead-letter-error': 'x'.repeat(1000)
		});
		const letter = (
			await consume(driver, sub(`${topic}.g.dlq`, { group: 'dlq' }), controller.signal).next()
		).value!;
		expect(letter.id).toBe('big');
		expect(letter.body.byteLength).toBe(body.byteLength);
		expect(letter.headers['bk-dead-letter-reason']).toBe('max-attempts');
		expect(letter.headers['bk-dead-letter-error']).toBeUndefined();
		controller.abort();
		await driver.close();
	});

	test('a message that fills max_payload to the last byte is dead-lettered too', async () => {
		const driver = await createDriver();
		const topic = topicName('brim');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const size = driver.capabilities.maxMessageBytes;
		connections.at(-1)!.publish((await driver.describe!(topic)).address, new Uint8Array(size));
		const controller = new AbortController();
		const delivery = (await consume(driver, sub(topic), controller.signal).next()).value!;
		await delivery.deadLetter({ 'bk-dead-letter-reason': 'invalid-message' });
		const letter = (
			await consume(driver, sub(`${topic}.g.dlq`, { group: 'dlq' }), controller.signal).next()
		).value!;
		expect(letter.body.byteLength).toBe(size);
		controller.abort();
		await driver.close();
	});

	test('aborting mid-batch loses nothing that was fetched', async () => {
		const driver = await createDriver();
		const topic = topicName('batch');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await driver.publish(['a', 'b', 'c'].map((id) => msg(topic, id)));
		const controller = new AbortController();
		const iterator = consume(driver, sub(topic, { leaseMs: 1500 }), controller.signal);
		const first = await iterator.next();
		if (first.done) throw new Error('expected a delivery');
		await first.value.ack();
		controller.abort();
		expect((await iterator.next()).done).toBe(true);
		// Buffered but undelivered copies come back, at the latest when their short lease runs out.
		const second = new AbortController();
		const again = consume(driver, sub(topic, { leaseMs: 1500 }), second.signal);
		const ids = new Set<string>();
		for (let i = 0; i < 2; i++) {
			const next = await again.next();
			if (next.done) break;
			ids.add(next.value.id);
			await next.value.ack();
		}
		second.abort();
		expect([...ids].sort()).toEqual(['b', 'c']);
		await driver.close();
	});

	test('consume fails when the stream is deleted underneath it', async () => {
		const driver = await createDriver();
		const topic = topicName('gone');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const controller = new AbortController();
		const next = consume(driver, sub(topic), controller.signal).next();
		await Bun.sleep(300);
		const { jetstreamManager } = await import('@nats-io/jetstream');
		const connection = await connect({ servers: NATS_URL });
		connections.push(connection);
		const jsm = await jetstreamManager(connection);
		await jsm.streams.delete(`${prefix}_${topic.replaceAll('_', '_u').replaceAll('.', '_p')}`);
		await expect(next).rejects.toThrow();
		controller.abort();
	}, 30_000);

	test('consume surfaces a failure that is not a missing group as is', async () => {
		const connection = await connect({ servers: NATS_URL });
		const driver = nats({ connection, prefix });
		const topic = topicName('dropped');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		await connection.close();
		const error = await consume(driver, sub(topic), new AbortController().signal)
			.next()
			.catch((e: unknown) => e);
		expect(error).toBeInstanceOf(Error);
		expect((error as Error).message).not.toMatch(/does not exist/);
	});

	test('closing the driver ends a waiting consume without an error', async () => {
		const driver = await createDriver();
		const topic = topicName('close');
		await driver.ensure({ topics: [{ name: topic, groups: ['g'] }] });
		const next = consume(driver, sub(topic), new AbortController().signal).next();
		await Bun.sleep(300);
		await driver.close();
		expect((await next).done).toBe(true);
		await expect(driver.publish([msg(topic, 'late')])).rejects.toThrow(/closed/);
	});
});
