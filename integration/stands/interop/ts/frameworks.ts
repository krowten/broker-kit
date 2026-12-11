// The FastStream and Watermill recipes, run: broker-kit topics shared with a Python service on
// FastStream (shipping) and a Go service on Watermill (payments) over RabbitMQ, NATS JetStream and
// Redis Streams. Each library gets drivers with a key prefix of its own (`fs`, `wm`), so their
// topics stay apart; on Redis the drivers carry the recipes' entryFormat. `node frameworks.ts
// contract` creates the topology and writes the AsyncAPI documents the services read their names
// from; `node frameworks.ts` places two orders on each broker for each library and checks the
// replies, and on Redis the entries as they are in the stream.
import type { Driver } from 'broker-kit';

import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';

import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { BasicTracerProvider } from '@opentelemetry/sdk-trace-base';
import { connect } from '@nats-io/transport-node';
import { createBus } from 'broker-kit';
import { generateAsyncApi } from 'broker-kit/asyncapi';
import { nats } from 'broker-kit/nats';
import { rabbitmq } from 'broker-kit/rabbitmq';
import { redis } from 'broker-kit/redis';
import { createClient } from 'redis';

import { orderPlaced, paymentCaptured, shipmentCreated } from './contracts.ts';
import { openRabbitmq } from './drivers.ts';
import { fastStream } from './frameworks/faststream.ts';
import { watermill } from './frameworks/watermill.ts';

const { REDIS_URL = 'redis://localhost:6379', NATS_URL = 'nats://localhost:4222' } = process.env;

const client = createClient({ url: REDIS_URL });
client.on('error', (error) => console.error(error));
await client.connect();
const connection = await connect({ servers: NATS_URL });

// #region faststream-driver
const fastStreamDriver = redis({ client, prefix: 'fs', entryFormat: fastStream });
// #endregion
// #region watermill-driver
const watermillDriver = redis({ client, prefix: 'wm', entryFormat: watermill });
// #endregion

const libraries = {
	faststream: { prefix: 'fs', redis: fastStreamDriver, reply: shipmentCreated, group: 'shipping' },
	watermill: { prefix: 'wm', redis: watermillDriver, reply: paymentCaptured, group: 'payments' }
};
const hosts = { rabbitmq: 'rabbitmq:5672', nats: 'nats:4222', redis: 'redis:6379' };
const driversOf = (
	library: (typeof libraries)[keyof typeof libraries]
): Record<string, Driver> => ({
	rabbitmq: rabbitmq({ connect: openRabbitmq, prefix: library.prefix }),
	nats: nats({ connection, prefix: library.prefix }),
	redis: library.redis
});

if (process.argv[2] === 'contract') {
	for (const [name, library] of Object.entries(libraries)) {
		for (const [broker, driver] of Object.entries(driversOf(library))) {
			await driver.ensure({
				topics: [
					{ name: orderPlaced.topic, groups: [] },
					{ name: library.reply.topic, groups: ['orders'] }
				]
			});
			const document = await generateAsyncApi({
				driver,
				info: { title: 'Shop', version: '1.0.0' },
				servers: { [broker]: { host: hosts[broker as keyof typeof hosts] } },
				contracts: [orderPlaced, library.reply],
				consumes: [
					{ contract: orderPlaced, group: library.group },
					{ contract: library.reply, group: 'orders' }
				]
			});
			await writeFile(`/contract/${broker}-${name}.json`, JSON.stringify(document, null, 2));
			await driver.close();
		}
	}
	console.log('framework contracts written');
	process.exit(0);
}

// The application's OpenTelemetry setup: without it there is no trace context to send.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
trace.setGlobalTracerProvider(new BasicTracerProvider());
propagation.setGlobalPropagator(new W3CTraceContextPropagator());
const tracer = trace.getTracer('orders');

const source = { faststream: 'shipping', watermill: 'payments' };
for (const [name, library] of Object.entries(libraries)) {
	for (const [broker, driver] of Object.entries(driversOf(library))) {
		const bus = createBus({ driver, source: 'orders' });
		type Reply = { orderId: string; id: string; source: string; subject?: string; trace?: string };
		const replies: Reply[] = [];
		const consumer = bus.subscribe(library.reply, 'orders', ({ orderId }, ctx) => {
			const { id, source, subject } = ctx.event;
			replies.push({ orderId, id, source, subject, trace: ctx.headers.traceparent });
		});
		await consumer.ready;
		const checkout = tracer.startSpan('checkout');
		await context.with(trace.setSpan(context.active(), checkout), async () => {
			for (const orderId of ['o-2001', 'o-2002']) {
				await bus.publish(
					orderPlaced,
					{ orderId, customer: 'ada@example.com', items: [{ sku: 'KB-87', quantity: 1 }] },
					{ subject: orderId }
				);
			}
		});
		checkout.end();
		const traceId = checkout.spanContext().traceId;
		for (let i = 0; i < 400 && replies.length < 2; i++) await new Promise((r) => setTimeout(r, 25));
		assert.deepEqual(
			replies
				.map(({ id: _, trace: __, ...rest }) => rest)
				.sort((a, b) => a.orderId.localeCompare(b.orderId)),
			['o-2001', 'o-2002'].map((orderId) => ({
				orderId,
				source: source[name as keyof typeof source],
				subject: orderId
			})),
			`${name} on ${broker}: a reply to each order, with its subject carried over`
		);
		assert.ok(
			replies.every((r) => /^[0-9a-f-]{36}$/.test(r.id)),
			`${name} on ${broker}: reply ids`
		);
		assert.ok(
			replies.every((r) => r.trace?.startsWith(`00-${traceId}-`)),
			`${name} on ${broker}: each reply carries the order's trace: ${JSON.stringify(replies)}`
		);

		if (broker === 'redis') {
			// The orders as the other library read them: in its own layout, and still in the stream,
			// since it acknowledges with XACK, which keeps the entry.
			const stream = `${library.prefix}:{${orderPlaced.topic}}:stream`;
			const entries = (await client.xRange(stream, '-', '+')) ?? [];
			const fields = entries.map((e) =>
				Object.keys(e.message ?? {})
					.sort()
					.join(',')
			);
			const expected =
				name === 'faststream' ? '__data__' : '_watermill_message_uuid,metadata,payload';
			assert.deepEqual(fields, [expected, expected], `${name}: the orders are in its layout`);
			// #region redis-trim-acked
			// Delete the entries every group has acknowledged (Redis 8.2+); unacknowledged ones stay.
			await client.sendCommand(['XTRIM', stream, 'MAXLEN', '0', 'ACKED']);
			// #endregion
			assert.equal(
				await client.xLen(stream),
				0,
				`${name}: XTRIM ... ACKED cleared the read orders`
			);
		}
		await bus.close();
		console.log(`${name} on ${broker}: both directions carried two messages`);
	}
}
await connection.close();
await client.close();
process.exit(0);
