// A small shop on one broker (env DRIVER), one role per container:
//   api        HTTP on :3000. POST /orders stores the order in PostgreSQL, enqueues the confirmation
//              email and publishes `order.placed`; on the PostgreSQL broker all three in one
//              transaction (prepare + publishIn). Admin: GET /admin/stats, GET /admin/dead-letters,
//              POST /admin/requeue and POST /admin/purge with {"queue": "email|billing|analytics"}.
//   worker     sends the confirmation emails through a fake mailer: `flaky.*` addresses fail once,
//              `@bounce.test` ones always (until MAIL_FIXED=1), so they end as dead letters.
//   billing    subscriber group `billing`: an invoice row per order; some orders fail once.
//   analytics  subscriber group `analytics`: counts orders; some fail once.
//   raw        publishes one invalid job and one invalid event through the driver, past the
//              bus's validation, and prints their ids.
// Every handler run appends `orderId attempt name ok|fail messageId atMs` to $OUT/<role>-<name>.log.
// Services run under `node --import ./telemetry.mjs`; run.ts starts them and asserts on the result.

import { appendFileSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';

import { orderEmail, orderInput, orderPlaced } from './contracts.mjs';

const {
	PKG,
	DRIVER = '',
	NAME = 'app',
	OUT = '/out',
	MAIL_FIXED,
	DATABASE_URL = 'postgres://shop:shop@postgres:5432/shop'
} = process.env;
const role = process.argv[2];
const { createBus, JOB_GROUP } = await import(PKG);
// The raw sender is a tool, not a service: no SDK.
const { shutdownTelemetry } =
	role === 'raw' ? { shutdownTelemetry: async () => {} } : await import('./telemetry.mjs');

/** The queue tables of the PostgreSQL broker, next to the shop's own in the same database. */
const QUEUE_SCHEMA = 'shop_queue';
const log = (...args) => console.error(new Date().toISOString(), NAME, ...args);
const db = new pg.Pool({ connectionString: DATABASE_URL, max: 10 });
db.on('error', (error) => log('pool error:', error.message));

/** The driver; `publishIn` only on PostgreSQL, `close` closes what was opened for the driver. */
async function open() {
	switch (DRIVER) {
		case 'postgres': {
			const { postgres, publishIn } = await import(`${PKG}/postgres`);
			const driver = postgres({ pool: db, schema: QUEUE_SCHEMA, onError: (e) => log(e.message) });
			return { driver, publishIn, close: async () => {} };
		}
		case 'rabbitmq': {
			const { rabbitmq } = await import(`${PKG}/rabbitmq`);
			const { default: rhea } = await import('rhea');
			const connect = () =>
				rhea.connect({
					host: 'rabbitmq',
					port: 5672,
					username: 'broker_kit',
					password: 'broker_kit',
					idle_time_out: 10_000
				});
			return { driver: rabbitmq({ connect }), close: async () => {} };
		}
		case 'nats': {
			const { nats } = await import(`${PKG}/nats`);
			const { connect } = await import('@nats-io/transport-node');
			const connection = await connect({ servers: 'nats://nats:4222', maxReconnectAttempts: -1 });
			return { driver: nats({ connection }), close: () => connection.close() };
		}
		case 'redis': {
			const { redis } = await import(`${PKG}/redis`);
			const { createClient } = await import('redis');
			const client = createClient({ url: 'redis://redis:6379' });
			client.on('error', (error) => log('redis error:', error.message));
			await client.connect();
			return { driver: redis({ client }), close: () => client.close() };
		}
		default:
			throw new Error(`unknown DRIVER "${DRIVER}"`);
	}
}

const { driver, publishIn, close } = await open();
const bus = createBus({
	driver,
	source: `shop-${role}`,
	shutdownTimeoutMs: 10_000,
	onError: (error, { topic, group, phase }) =>
		log(`onError ${phase} ${topic}/${group}:`, error?.message ?? error)
});

/** The number at the end of an order id: the fake failures below are keyed on it. */
const numberOf = (orderId) => Number(orderId.split('-').pop());
const record = (orderId, ctx, ok) =>
	appendFileSync(
		`${OUT}/${role}-${NAME}.log`,
		`${orderId} ${ctx.attempt} ${NAME} ${ok ? 'ok' : 'fail'} ${ctx.id} ${Date.now()}\n`
	);
/** Runs `step`, recording the attempt as ok or failed. */
async function attempt(orderId, ctx, step) {
	try {
		await step();
	} catch (error) {
		record(orderId, ctx, false);
		throw error;
	}
	record(orderId, ctx, true);
}

const ready = (name) => {
	writeFileSync(`${OUT}/ready-${name}`, '');
	log('ready');
};
let server;
process.once('SIGTERM', () => {
	const started = Date.now();
	log('SIGTERM: closing');
	(async () => {
		await new Promise((resolve) => (server ? server.close(resolve) : resolve()));
		await bus.close();
		await close();
		await db.end();
		await shutdownTelemetry();
	})().then(
		() => {
			log(`closed in ${Date.now() - started} ms`);
			process.exit(0);
		},
		(error) => {
			log('close failed:', error);
			process.exit(1);
		}
	);
});

if (role === 'worker') {
	const mailer = async ({ email }, attemptNo) => {
		await sleep(50 + Math.random() * 100);
		if (email.endsWith('@bounce.test') && !MAIL_FIXED) throw new Error('Mailbox does not exist');
		if (email.startsWith('flaky.') && attemptNo === 1) throw new Error('SMTP timeout');
	};
	const worker = bus.work(
		orderEmail,
		(payload, ctx) => attempt(payload.orderId, ctx, () => mailer(payload, ctx.attempt)),
		{ concurrency: 5, maxAttempts: 3, backoff: (n) => 300 * n, timeoutMs: 5_000 }
	);
	await worker.ready;
	ready(NAME);
} else if (role === 'billing') {
	await db.query(
		'CREATE TABLE IF NOT EXISTS invoices (order_id text PRIMARY KEY, amount numeric NOT NULL)'
	);
	const billing = bus.subscribe(
		orderPlaced,
		'billing',
		({ orderId, total }, ctx) =>
			attempt(orderId, ctx, async () => {
				await sleep(20 + Math.random() * 50);
				if (numberOf(orderId) % 4 === 0 && ctx.attempt === 1) throw new Error('Ledger locked');
				// Idempotent: a second delivery of the same order writes nothing.
				await db.query(
					'INSERT INTO invoices (order_id, amount) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING',
					[orderId, total]
				);
			}),
		{ concurrency: 5, maxAttempts: 4, backoff: (n) => 200 * n }
	);
	await billing.ready;
	ready(NAME);
} else if (role === 'analytics') {
	const analytics = bus.subscribe(
		orderPlaced,
		'analytics',
		({ orderId }, ctx) =>
			attempt(orderId, ctx, async () => {
				await sleep(10 + Math.random() * 30);
				if (numberOf(orderId) % 3 === 0 && ctx.attempt === 1) throw new Error('Warehouse busy');
			}),
		{ concurrency: 5, maxAttempts: 4, backoff: (n) => 200 * n }
	);
	await analytics.ready;
	ready(NAME);
} else if (role === 'api') {
	await db.query(
		'CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY, email text NOT NULL, total numeric NOT NULL)'
	);
	const queues = {
		email: [orderEmail, JOB_GROUP],
		billing: [orderPlaced, 'billing'],
		analytics: [orderPlaced, 'analytics']
	};
	const stats = async (dead) =>
		Object.fromEntries(
			await Promise.all(
				Object.entries(queues).map(async ([name, [contract, group]]) => [
					name,
					dead ? await bus.deadLetters(contract, group).stats() : await bus.stats(contract, group)
				])
			)
		);
	const view = (letter) => ({
		id: letter.id,
		ceId: letter.headers['ce-id'],
		reason: letter.reason,
		attempts: letter.attempts,
		error: letter.error,
		group: letter.group,
		body: new TextDecoder().decode(letter.body)
	});

	async function placeOrder({ id, email, total }) {
		const job = { orderId: id, email };
		const event = { orderId: id, email, total };
		const insert = [
			'INSERT INTO orders (id, email, total) VALUES ($1, $2, $3)',
			[id, email, total]
		];
		if (publishIn) {
			const client = await db.connect();
			try {
				await client.query('BEGIN');
				const messages = [
					await bus.prepare(orderEmail, job, { subject: id }),
					await bus.prepare(orderPlaced, event, { subject: id })
				];
				await publishIn(client, messages, { schema: QUEUE_SCHEMA });
				// The order row goes last: when it fails (a repeated id), the messages go with it.
				await client.query(...insert);
				await client.query('COMMIT');
				return { jobId: messages[0].id, eventId: messages[1].id };
			} catch (error) {
				await client.query('ROLLBACK');
				throw error;
			} finally {
				client.release();
			}
		}
		// shortcut: no outbox, a crash between the insert and the sends loses the messages; the
		// PostgreSQL broker shows the transactional way.
		await db.query(...insert);
		const [{ id: jobId }, { id: eventId }] = await Promise.all([
			bus.enqueue(orderEmail, job, { subject: id }),
			bus.publish(orderPlaced, event, { subject: id })
		]);
		return { jobId, eventId };
	}

	async function route(method, path, body) {
		if (method === 'GET' && path === '/health') return [200, { ok: true }];
		if (method === 'POST' && path === '/orders') {
			const input = orderInput.safeParse(body);
			if (!input.success) return [400, { error: input.error.message }];
			try {
				return [201, { orderId: input.data.id, ...(await placeOrder(input.data)) }];
			} catch (error) {
				if (error.code === '23505') return [409, { error: `order ${input.data.id} exists` }];
				throw error;
			}
		}
		if (method === 'GET' && path === '/admin/stats') return [200, await stats(false)];
		if (method === 'GET' && path === '/admin/dead-letters') return [200, await stats(true)];
		const queue = queues[body?.queue];
		if (method === 'POST' && path === '/admin/requeue' && queue) {
			const letters = [];
			const moved = await bus
				.deadLetters(...queue)
				.requeue({ onLetter: (letter) => letters.push(view(letter)) });
			return [200, { moved, letters }];
		}
		if (method === 'POST' && path === '/admin/purge' && queue) {
			// Reads the dead letters away, for messages that can never succeed (invalid ones).
			const letters = [];
			const reader = bus.deadLetters(...queue).consume((letter) => void letters.push(view(letter)));
			await reader.ready;
			const deadline = Date.now() + 10_000;
			for (let idle = 0; idle < 3 && Date.now() < deadline;) {
				await sleep(300);
				const { waiting = 0, inFlight = 0 } = await bus.deadLetters(...queue).stats();
				idle = waiting + inFlight === 0 ? idle + 1 : 0;
			}
			await reader.close();
			return [200, { letters }];
		}
		return [404, { error: `no route ${method} ${path}` }];
	}

	server = createServer(async (req, res) => {
		let status = 500;
		let reply;
		try {
			let text = '';
			for await (const chunk of req) text += chunk;
			[status, reply] = await route(req.method, req.url, text ? JSON.parse(text) : undefined);
		} catch (error) {
			log(`${req.method} ${req.url} failed:`, error);
			reply = { error: error.message };
		}
		res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(reply));
	});
	await new Promise((resolve) => server.listen(3000, resolve));
	ready(NAME);
} else if (role === 'raw') {
	// Valid envelopes, invalid payloads: an old producer or another team's service.
	const send = async (topic, data) => {
		const id = crypto.randomUUID();
		const headers = {
			'ce-specversion': '1.0',
			'ce-id': id,
			'ce-source': 'legacy-importer',
			'ce-type': topic,
			'content-type': 'application/json'
		};
		await driver.publish([
			{ id, topic, headers, body: new TextEncoder().encode(JSON.stringify(data)) }
		]);
		return id;
	};
	const jobId = await send(orderEmail.topic, { orderId: 'bad-1', email: 'not-an-email' });
	const eventId = await send(orderPlaced.topic, { orderId: 'bad-1', email: 'x@shop.test' });
	console.log(JSON.stringify({ jobId, eventId }));
	await bus.close();
	await close();
	await db.end();
} else {
	throw new Error('usage: node shop.mjs api|worker|billing|analytics|raw');
}
