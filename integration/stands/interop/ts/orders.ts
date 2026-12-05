// The TypeScript side of the interop stand: the orders service. It places two orders on RabbitMQ,
// NATS and Redis and waits for the replies of the Python and Go services there; on PostgreSQL it
// handles the job and the event the Python billing service sent with SQL. Beside the library, a raw
// AMQP 1.0 receiver on a queue of its own per RabbitMQ topic records the messages as they were on
// the wire; the stand compares everything with what the other services wrote down.
import type { Message } from 'rhea';
import type { Bus, Middleware } from 'broker-kit';

import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';

import { context, propagation, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { BasicTracerProvider } from '@opentelemetry/sdk-trace-base';
import { createBus } from 'broker-kit';
import { rabbitmq } from 'broker-kit/rabbitmq';

import {
	invoiceCreated,
	orderPlaced,
	paymentCaptured,
	sendEmail,
	shipmentCreated
} from './contracts.ts';
import { createDrivers, openRabbitmq } from './drivers.ts';

// The application's OpenTelemetry setup: without it there is no trace context to send.
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
trace.setGlobalTracerProvider(new BasicTracerProvider());
propagation.setGlobalPropagator(new W3CTraceContextPropagator());

const drivers = await createDrivers();

/** Everything a handler got, per broker: the stand's checks read it. */
type Handled = {
	broker: string;
	topic: string;
	id: string;
	source: string;
	type: string;
	subject: string | undefined;
	headers: Record<string, string>;
	payload: unknown;
};
const handled: Handled[] = [];
const observe = (broker: string): Middleware => ({
	async consume({ contract, message }, next) {
		await next();
		const { id, source, type, subject, headers, payload } = message;
		handled.push({ broker, topic: contract.topic, id, source, type, subject, headers, payload });
	}
});

// One bus per broker. The middleware only records what the handlers got.
const bus = createBus({
	driver: drivers.rabbitmq,
	source: 'orders',
	middleware: [observe('rabbitmq')]
});

// The observers: a group `wire` of their own on each RabbitMQ topic, read with plain rhea.
const topics = ['order.placed', 'shipment.created', 'invoice.created', 'payment.captured'];
type Wire = {
	headers: Record<string, unknown>;
	contentType: unknown;
	messageId: unknown;
	body: string;
};
const raw: Record<string, Wire[]> = Object.fromEntries(topics.map((topic) => [topic, []]));
const observer = rabbitmq({ connect: openRabbitmq });
await observer.ensure({ topics: topics.map((name) => ({ name, groups: ['wire'] })) });
const wire = openRabbitmq();
for (const topic of topics) {
	const receiver = wire.open_receiver({
		source: { address: `/queues/${encodeURIComponent(`bk.${topic}:wire`)}` }
	});
	receiver.on('message', ({ message }: { message: Message }) => {
		raw[topic]!.push({
			headers: message.application_properties ?? {},
			contentType: message.content_type,
			messageId: message.message_id,
			body: Buffer.from((message.body as { content: Uint8Array }).content).toString('utf8')
		});
	});
}

// Capture what the handlers print; the stand's checks read it.
const printed: string[] = [];
const log = console.log;
console.log = (...args) => {
	printed.push(args.join(' '));
	log(...args);
};

// #region interop-ts-subscribe
const shipments = bus.subscribe(
	shipmentCreated,
	'orders',
	({ orderId, carrier, trackingNumber }, ctx) => {
		console.log(
			`order ${orderId} shipped with ${carrier}, tracking ${trackingNumber} ` +
				`(event from "${ctx.event.source}", id ${ctx.event.id})`
		);
	}
);
const invoices = bus.subscribe(invoiceCreated, 'orders', ({ orderId, amount, currency }, ctx) => {
	console.log(
		`order ${orderId} invoiced ${amount} ${currency} ` +
			`(event from "${ctx.event.source}", id ${ctx.event.id})`
	);
});
await Promise.all([shipments.ready, invoices.ready]);
// #endregion

// Every bus answers the Go payments service; NATS and Redis also the Python shipping services.
const paid = (bus: Bus) =>
	bus.subscribe(paymentCaptured, 'orders', ({ orderId, amount, currency }, ctx) => {
		console.log(`order ${orderId} paid ${amount} ${currency} (event from "${ctx.event.source}")`);
	});
const buses: Record<string, Bus> = { rabbitmq: bus };
const ready = [paid(bus).ready];
for (const broker of ['nats', 'redis'] as const) {
	const other = createBus({
		driver: drivers[broker],
		source: 'orders',
		middleware: [observe(broker)]
	});
	buses[broker] = other;
	ready.push(
		paid(other).ready,
		other.subscribe(shipmentCreated, 'orders', ({ orderId }, ctx) => {
			console.log(`order ${orderId} shipped (${broker}, event from "${ctx.event.source}")`);
		}).ready
	);
}
const pgBus = createBus({
	driver: drivers.postgres,
	source: 'orders',
	middleware: [observe('postgres')]
});
// #region interop-ts-postgres
// The job and the event the Python billing service sends with broker_kit.enqueue and .publish.
const mailer = pgBus.work(sendEmail, ({ to, template }, ctx) => {
	console.log(`email "${template}" to ${to} (job from "${ctx.event.source}", id ${ctx.event.id})`);
});
const billed = pgBus.subscribe(invoiceCreated, 'orders', ({ orderId, amount }, ctx) => {
	console.log(`order ${orderId} invoiced ${amount} (event from "${ctx.event.source}" over SQL)`);
});
// #endregion
await Promise.all([...ready, mailer.ready, billed.ready]);

const tracer = trace.getTracer('orders');
const checkout = tracer.startSpan('checkout');
const sent: Record<string, Array<{ orderId: string; id: string; subject: string }>> = {};
await context.with(trace.setSpan(context.active(), checkout), async () => {
	// #region interop-ts-publish
	for (const orderId of ['o-1001', 'o-1002']) {
		await bus.publish(
			orderPlaced,
			{ orderId, customer: 'ada@example.com', items: [{ sku: 'KB-87', quantity: 1 }] },
			{ subject: orderId }
		);
		console.log(`placed order ${orderId}`);
	}
	// #endregion
	for (const broker of ['nats', 'redis']) {
		sent[broker] = [];
		for (const orderId of ['o-1001', 'o-1002']) {
			// NATS carries the subject percent-encoded; the space and the non-ASCII letters must survive.
			const subject = broker === 'nats' ? `${orderId} Ünï "q" 50%` : orderId;
			const { id } = await buses[broker]!.publish(
				orderPlaced,
				{ orderId, customer: 'ada@example.com', items: [{ sku: 'KB-87', quantity: 1 }] },
				{ subject }
			);
			sent[broker]!.push({ orderId, id, subject });
		}
	}
});
checkout.end();

// RabbitMQ: shipping, billing and payments answer each order; NATS and Redis: shipping and
// payments; PostgreSQL: one job and one event.
const expected = { rabbitmq: 6, nats: 4, redis: 4, postgres: 2 };
const counts = () =>
	Object.fromEntries(
		Object.keys(expected).map((b) => [b, handled.filter((h) => h.broker === b).length])
	);
for (let i = 0; i < 600 && JSON.stringify(counts()) !== JSON.stringify(expected); i++) {
	await new Promise((resolve) => setTimeout(resolve, 25));
}
await new Promise((resolve) => setTimeout(resolve, 300));
assert.deepEqual(counts(), expected, 'every reply, the job and the event arrived');

await writeFile(
	'/out/orders.json',
	JSON.stringify({ traceId: checkout.spanContext().traceId, raw, printed, handled, sent }, null, 2)
);
wire.close();
await observer.close();
await Promise.all([...Object.values(buses), pgBus].map((b) => b.close()));
console.log = log;
process.exit(0);
