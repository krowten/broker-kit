// What `Driver.describe` names is where the broker really keeps the messages: on each live dev
// broker, a message written with the broker's own client at the described address reaches the
// driver's consumer, and a message the driver publishes is read natively from the described group.
import type { Message } from 'rhea';
import type { RedisClientType } from 'redis';

import type { Driver, Headers, Subscription } from '../driver.ts';

import { afterAll, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { jetstream, jetstreamManager } from '@nats-io/jetstream';
import { connect as natsConnect, headers as natsHeaders } from '@nats-io/transport-node';
import { Pool } from 'pg';
import { createClient } from 'redis';
import rhea from 'rhea';

import { nats } from '../drivers/nats/index.ts';
import { postgres } from '../drivers/postgres/index.ts';
import { rabbitmq } from '../drivers/rabbitmq/index.ts';
import { redis } from '../drivers/redis/index.ts';

const {
	AMQP_URL = 'amqp://broker_kit:broker_kit@localhost:5672',
	AMQP_MANAGEMENT_URL = 'http://broker_kit:broker_kit@localhost:15672',
	NATS_URL = 'nats://localhost:4222',
	REDIS_URL = 'redis://localhost:6379',
	DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit'
} = process.env;

const run = crypto.randomUUID().replaceAll('-', '').slice(0, 8);
// A topic and group with every character that the drivers escape or encode.
const topic = 'order.placed_v-2';
const group = 'mail_out-1';
const cleanups: Array<() => Promise<unknown>> = [];
afterAll(async () => {
	for (const cleanup of cleanups.reverse()) await cleanup().catch(() => {});
});

const encoder = new TextEncoder();
const body = encoder.encode('{"orderId":"o-1"}');
const headersOf = (id: string): Headers => ({
	'ce-specversion': '1.0',
	'ce-id': id,
	'ce-source': 'outside',
	'ce-type': topic,
	'content-type': 'application/json'
});
const subscription: Subscription = {
	topic,
	group,
	maxInFlight: 1,
	leaseMs: 30_000,
	deadLetterTopic: `${topic}.${group}.dlq`
};

/** The first delivery of the group, acknowledged. */
async function consumeOne(driver: Driver) {
	const controller = new AbortController();
	const timer = setTimeout(() => controller.abort(), 10_000);
	try {
		for await (const delivery of driver.consume(subscription, controller.signal)) {
			await delivery.ack();
			// Abort before leaving the loop: a consumer that is only returned may keep its link open
			// and take the next message (RabbitMQ).
			controller.abort();
			return { id: delivery.id, headers: delivery.headers, body: delivery.body };
		}
		throw new Error('no delivery within 10 s');
	} finally {
		clearTimeout(timer);
		controller.abort();
	}
}

async function setUp(driver: Driver) {
	cleanups.push(() => driver.close());
	await driver.ensure({ topics: [{ name: topic, groups: [group] }] });
	// The described fields are loosely typed (bindings and `x-` extensions): read them as data.
	return (await driver.describe!(topic, group)) as any;
}

describe('the address describe gives is where publish writes', () => {
	setDefaultTimeout(30_000);
	test('rabbitmq', async () => {
		const { hostname: host, port, username, password } = new URL(AMQP_URL);
		const connect = () => rhea.connect({ host, port: Number(port), username, password });
		const prefix = `bka${run}`;
		const driver = rabbitmq({ connect, prefix });
		cleanups.push(async () => {
			const { username, password, origin } = new URL(AMQP_MANAGEMENT_URL);
			const authorization = `Basic ${btoa(`${username}:${password}`)}`;
			for (const kind of ['queues', 'exchanges']) {
				const items = (await (
					await fetch(`${origin}/api/${kind}/%2F`, { headers: { authorization } })
				).json()) as Array<{ name: string }>;
				for (const { name } of items.filter((i) => i.name.startsWith(`${prefix}.`))) {
					await fetch(`${origin}/api/${kind}/%2F/${encodeURIComponent(name)}`, {
						method: 'DELETE',
						headers: { authorization }
					});
				}
			}
		});
		const d = await setUp(driver);
		expect(d.channel.bindings.amqp.exchange.name).toBe(`${prefix}.${topic}`);

		const native = connect();
		cleanups.push(async () => native.close());
		const sender = native.open_sender({ target: { address: d.address } });
		await new Promise((resolve) => sender.once('sendable', resolve));
		const { 'content-type': contentType, ...rest } = headersOf('in-1');
		sender.send({
			message_id: 'in-1',
			content_type: contentType!,
			application_properties: Object.fromEntries(
				Object.entries(rest).map(([k, v]) => [`cloudEvents_${k.slice(3)}`, v])
			),
			body: rhea.message.data_section(Buffer.from(body))
		});
		expect((await consumeOne(driver)).id).toBe('in-1');

		await driver.publish([{ id: 'out-1', topic, headers: headersOf('out-1'), body }]);
		const receiver = native.open_receiver({
			source: { address: d.receive['x-amqp-queue'].address }
		});
		const got = await new Promise<Message>((resolve) =>
			receiver.once('message', ({ message }) => resolve(message))
		);
		expect(got.message_id).toBe('out-1');
	});

	test('nats', async () => {
		const prefix = `bkn${run}`;
		const connection = await natsConnect({ servers: NATS_URL });
		const jsm = await jetstreamManager(connection);
		cleanups.push(async () => {
			for await (const s of jsm.streams.list()) {
				if (s.config.name.startsWith(`${prefix}_`)) await jsm.streams.delete(s.config.name);
			}
			await connection.close();
		});
		const driver = nats({ connection, prefix });
		const d = await setUp(driver);

		const hdrs = natsHeaders();
		for (const [k, v] of Object.entries(headersOf('in-1'))) hdrs.set(k, v);
		const ack = await jetstream(connection).publish(d.address, body, { headers: hdrs });
		expect(ack.stream).toBe(d.channel['x-nats-stream']);
		expect((await consumeOne(driver)).id).toBe('in-1');

		await driver.publish([{ id: 'out-1', topic, headers: headersOf('out-1'), body }]);
		const consumer = await jetstream(connection).consumers.get(
			d.channel['x-nats-stream'],
			d.receive['x-nats-consumer'].name
		);
		const info = await consumer.info();
		expect(info.config.filter_subjects).toEqual(d.receive['x-nats-consumer'].filterSubjects);
		const got = await consumer.next({ expires: 5000 });
		expect(got?.headers?.get('ce-id')).toBe('out-1');
		got?.ack();
	});

	test('redis', async () => {
		const prefix = `bkr${run}`;
		const client = createClient({ url: REDIS_URL }) as RedisClientType;
		await client.connect();
		cleanups.push(async () => {
			for await (const keys of client.scanIterator({ MATCH: `${prefix}:*` })) {
				if (keys.length) await client.del(keys);
			}
			await client.close();
		});
		const driver = redis({ client, prefix, pollIntervalMs: 200 });
		const d = await setUp(driver);

		// The entry layout of the Redis driver page: id, headers (as JSON), body.
		await client.xAdd(d.address, '*', {
			id: 'in-1',
			headers: JSON.stringify(headersOf('in-1')),
			body: Buffer.from(body)
		});
		expect((await consumeOne(driver)).id).toBe('in-1');

		await driver.publish([{ id: 'out-1', topic, headers: headersOf('out-1'), body }]);
		const { name, streams } = d.receive['x-redis-group'];
		expect(streams[0]).toBe(d.address);
		const reply = await client.xReadGroup(
			name,
			'native',
			{ key: streams[0], id: '>' },
			{ COUNT: 1 }
		);
		expect((reply as any)[0].messages[0].message.id).toBe('out-1');
	});

	test('postgres', async () => {
		const schema = `bk_addr_${run}`;
		const pool = new Pool({ connectionString: DATABASE_URL, max: 4 });
		cleanups.push(async () => {
			await pool.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
			await pool.end();
		});
		const driver = postgres({ pool, schema, pollIntervalMs: 200 });
		const d = await setUp(driver);

		// Other languages send with the public SQL function; `type` is the channel address.
		await pool.query(
			`SELECT ${d.channel['x-postgres-schema']}.publish(type => $1, data => $2::jsonb, source => 'outside', id => 'in-1')`,
			[d.address, new TextDecoder().decode(body)]
		);
		const got = await consumeOne(driver);
		expect(got.id).toBe('in-1');
		expect(got.headers['ce-type']).toBe(topic);
	});
});
