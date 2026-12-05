// The interop stand: Python and Go services with nothing from broker-kit in them exchange
// CloudEvents with a TypeScript service (broker-kit) over RabbitMQ (pika on AMQP 0-9-1, RabbitMQ's
// AMQP 1.0 client, Go), NATS JetStream (nats-py, Go), Redis Streams (redis-py, Go) and PostgreSQL
// (psycopg through the public SQL functions). Every outside service reads its exchanges, queues,
// subjects, streams and keys from the AsyncAPI documents the TypeScript side generates with its
// drivers. The stand then compares what each side recorded: type, source, id, content-type,
// traceparent and body. Every step runs in a container, so the host needs Bun and Docker only.
// Run through `bun run stand interop`; README.md says what it checks and why.

import { $, file, sleep, write } from 'bun';
import assert from 'node:assert/strict';
import { cp, mkdir } from 'node:fs/promises';

const { TARBALL, WORK } = process.env;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand interop`');

const PROJECT = 'bk-interop';
const NETWORK = `${PROJECT}_default`;
const NODE = 'node:24-alpine';
const PYTHON_IMAGE = 'bk-interop-python';
const GO_IMAGE = 'bk-interop-go';
const packages = [
	'@opentelemetry/api@1.9.1',
	'@opentelemetry/core@2',
	'@opentelemetry/sdk-trace-base@2',
	'@opentelemetry/context-async-hooks@2',
	'rhea',
	'@nats-io/transport-node',
	'@nats-io/jetstream',
	'redis',
	'pg',
	'zod',
	// The Watermill recipe's dependency, not broker-kit's.
	'@msgpack/msgpack@3'
];

const urls = {
	RABBITMQ_URL: 'amqp://broker_kit:broker_kit@rabbitmq:5672/%2F',
	NATS_URL: 'nats://nats:4222',
	REDIS_URL: 'redis://redis:6379',
	DATABASE_URL: 'postgresql://broker_kit:broker_kit@postgres:5432/broker_kit'
};
/** The long-running outside services: container name, image, command and environment. */
const services: Array<{
	name: string;
	image: string;
	command: string[];
	env: Record<string, string>;
}> = [
	{ name: 'shipping', image: PYTHON_IMAGE, command: ['python', '-u', 'shipping.py'], env: {} },
	{
		name: 'billing',
		image: PYTHON_IMAGE,
		command: ['python', '-u', 'billing.py'],
		env: { RABBITMQ_URL: 'amqp://broker_kit:broker_kit@rabbitmq:5672/' }
	},
	{
		name: 'shipping-nats',
		image: PYTHON_IMAGE,
		command: ['python', '-u', 'nats_shipping.py'],
		env: {}
	},
	{
		name: 'shipping-redis',
		image: PYTHON_IMAGE,
		command: ['python', '-u', 'redis_shipping.py'],
		env: {}
	},
	...(['rabbitmq', 'nats', 'redis'] as const).map((broker) => ({
		name: `payments-${broker}`,
		image: GO_IMAGE,
		command: [broker],
		env: {
			RABBITMQ_URL: 'amqp://broker_kit:broker_kit@rabbitmq:5672/',
			AMQP10_URL: 'amqp://rabbitmq:5672',
			REDIS_ADDR: 'redis:6379',
			OUT: `/out/payments-${broker}.jsonl`
		}
	})),
	// The recipes: FastStream (one process for every broker) and Watermill (frameworks.ts).
	{
		name: 'shipping-faststream',
		image: PYTHON_IMAGE,
		command: ['python', '-u', 'faststream_shipping.py'],
		env: {}
	},
	...(['rabbitmq', 'nats', 'redis'] as const).map((broker) => ({
		name: `payments-watermill-${broker}`,
		image: GO_IMAGE,
		command: [`${broker}-watermill`],
		env: { RABBITMQ_URL: 'amqp://broker_kit:broker_kit@rabbitmq:5672/', REDIS_ADDR: 'redis:6379' }
	}))
];
const container = (name: string) => `bk-interop-${name}`;

const user = `${process.getuid?.()}:${process.getgid?.()}`;
const app = `${WORK}/ts`;
const out = `${WORK}/out`;
const contract = `${WORK}/contract`;
const here = (path: string) => new URL(path, import.meta.url).pathname;
const compose = (args: string[]) =>
	$`docker compose -p ${PROJECT} -f ${here('compose.yaml')} ${args}`;
const envArgs = (env: Record<string, string>) =>
	Object.entries({ ...urls, ...env }).flatMap(([k, v]) => ['-e', `${k}=${v}`]);
/** A container on the stand's network, as this user, with /out and /contract mounted. */
const run = (args: string[]) =>
	$`docker run --network ${NETWORK} --user ${user} -e HOME=/tmp -v ${out}:/out -v ${contract}:/contract ${args}`
		.nothrow()
		.quiet();
const node = (program: string, ...args: string[]) =>
	run([
		'--rm',
		...envArgs({ RABBITMQ_HOST: 'rabbitmq' }),
		'-v',
		`${app}:/app`,
		'-w',
		'/app',
		NODE,
		'timeout',
		'90',
		'node',
		program,
		...args
	]);

const failures: string[] = [];
function check(name: string, run: () => void) {
	try {
		run();
		console.log(`PASS  ${name}`);
	} catch (error) {
		failures.push(name);
		console.log(`FAIL  ${name}\n${String(error).replace(/^/gm, '      ')}`);
	}
}
function step(name: string, result: { exitCode: number; stdout: Buffer; stderr: Buffer }) {
	console.log(`${result.exitCode === 0 ? 'PASS' : 'FAIL'}  ${name}`);
	if (result.exitCode !== 0) {
		failures.push(name);
		console.log(`${result.stdout}${result.stderr}`.trim().replace(/^/gm, '      '));
	}
	return result.exitCode === 0;
}

await mkdir(out, { recursive: true });
await mkdir(contract, { recursive: true });
await cp(here('ts'), app, { recursive: true });
await write(`${app}/package.json`, JSON.stringify({ private: true, type: 'module' }));

try {
	const install =
		await $`docker run --rm --user ${user} -e HOME=/tmp -v ${app}:/app -v ${TARBALL}:/stand/broker-kit.tgz:ro -w /app ${NODE} npm install --no-audit --no-fund --loglevel=error /stand/broker-kit.tgz ${packages}`
			.nothrow()
			.quiet();
	if (install.exitCode !== 0) throw new Error(`npm install failed\n${install.stderr}`);
	await $`docker build -q -t ${PYTHON_IMAGE} ${here('python')}`.quiet();
	await $`docker build -q -t ${GO_IMAGE} ${here('go')}`.quiet();
	await compose(['up', '-d', '--wait']).quiet();

	// The orders service's topology and its AsyncAPI documents come first: the others read them.
	if (
		!step('the TypeScript service wrote an AsyncAPI document per broker', await node('contract.ts'))
	) {
		throw new Error('no contract');
	}
	if (
		!step(
			'the TypeScript side wrote the AsyncAPI documents for FastStream and Watermill',
			await node('frameworks.ts', 'contract')
		)
	) {
		throw new Error('no contract');
	}
	for (const service of services) {
		await run([
			'-d',
			'--name',
			container(service.name),
			...envArgs({ OUT: `/out/${service.name}.jsonl`, ...service.env }),
			service.image,
			...service.command
		]);
	}
	// Each service creates its group on start; a group only receives what is published after it
	// exists, so the orders must not go out before every service says it is waiting.
	for (const service of services) {
		let logs = '';
		for (let i = 0; i < 240 && !logs.includes('waiting for orders'); i++) {
			await sleep(250);
			logs = await $`docker logs ${container(service.name)}`.nothrow().text();
		}
		if (!logs.includes('waiting for orders')) {
			const all = await $`docker logs ${container(service.name)} 2>&1`.nothrow().text();
			throw new Error(`${service.name} did not start:\n${all}`);
		}
	}
	step(
		'the Python billing service sent a job and an event with SQL',
		await run([
			'--rm',
			...envArgs({ OUT: '/out/billing-postgres.jsonl' }),
			PYTHON_IMAGE,
			'python',
			'-u',
			'postgres_billing.py'
		])
	);

	if (
		step(
			'the TypeScript service ran and saw every reply, the job and the event',
			await node('orders.ts')
		)
	) {
		await compare();
		await compareOthers();
	}
	step(
		'FastStream and Watermill exchanged two orders each with broker-kit on RabbitMQ, NATS and Redis',
		await node('frameworks.ts')
	);
	for (const service of services) {
		const logs = await $`docker logs ${container(service.name)} 2>&1`.nothrow().text();
		console.log(logs.trim().replace(/^/gm, `      ${service.name}: `));
	}
} catch (error) {
	failures.push(String(error));
	console.log(String(error), (error as { stderr?: Buffer }).stderr?.toString() ?? '');
} finally {
	await $`docker rm -f ${services.map((s) => container(s.name))}`.nothrow().quiet();
	await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
}

console.log(failures.length ? `interop: ${failures.length} failed` : 'interop: all passed');
process.exit(failures.length ? 1 : 0);

type Wire = {
	headers: Record<string, unknown>;
	contentType?: unknown;
	messageId?: unknown;
	body: string;
};
type Recorded = Wire & {
	direction: 'received' | 'sent';
	content_type: unknown;
	message_id: unknown;
};

async function compare() {
	const ts = (await file(`${out}/orders.json`).json()) as {
		traceId: string;
		raw: Record<string, Wire[]>;
		printed: string[];
	};
	const read = async (name: string) =>
		(await file(`${out}/${name}.jsonl`).text())
			.split('\n')
			.filter(Boolean)
			.map((line) => JSON.parse(line) as Recorded);
	const services = [
		{ name: 'shipping', protocol: 'AMQP 0-9-1, pika', topic: 'shipment.created', verb: 'shipped' },
		{ name: 'billing', protocol: 'AMQP 1.0', topic: 'invoice.created', verb: 'invoiced' }
	];
	const orders = ts.raw['order.placed']!;
	const rfc3339 = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$/;
	/** The CloudEvents AMQP binding, binary mode, as each side recorded it. */
	const binding = (
		m: { headers: Record<string, unknown> },
		type: string,
		source: string,
		subject: string
	) => {
		assert.equal(m.headers.cloudEvents_specversion, '1.0');
		assert.equal(m.headers.cloudEvents_type, type);
		assert.equal(m.headers.cloudEvents_source, source);
		assert.equal(m.headers.cloudEvents_subject, subject);
		assert.match(String(m.headers.cloudEvents_time), rfc3339);
		assert.equal(
			Object.keys(m.headers).filter((k) => k.startsWith('ce-') || k === 'content-type').length,
			0,
			'no ce-* or content-type application property'
		);
	};

	for (const service of services) {
		const records = await read(service.name);
		const received = records.filter((m) => m.direction === 'received');
		const sent = records.filter((m) => m.direction === 'sent');
		const replies = ts.raw[service.topic]!;
		check(`${service.name}: both directions carried two messages`, () => {
			assert.equal(orders.length, 2);
			assert.equal(received.length, 2);
			assert.equal(sent.length, 2);
			assert.equal(replies.length, 2);
		});
		for (const order of orders) {
			const orderId = (JSON.parse(order.body) as { orderId: string }).orderId;
			check(`TypeScript to Python (${service.protocol}): ${orderId}`, () => {
				const got = received.find((m) => m.headers.cloudEvents_id === order.headers.cloudEvents_id);
				assert.ok(got, `${service.name} received the message with the same cloudEvents_id`);
				assert.deepEqual(got.headers, order.headers, 'the attributes are the ones on the wire');
				binding(got, 'order.placed', 'orders', orderId);
				assert.equal(got.content_type, 'application/json');
				assert.equal(order.contentType, 'application/json');
				assert.equal(got.message_id, order.headers.cloudEvents_id);
				assert.equal(order.messageId, order.headers.cloudEvents_id);
				assert.match(
					String(got.headers.traceparent),
					new RegExp(`^00-${ts.traceId}-[0-9a-f]{16}-0[01]$`)
				);
				assert.deepEqual(JSON.parse(got.body), {
					orderId,
					customer: 'ada@example.com',
					items: [{ sku: 'KB-87', quantity: 1 }]
				});
			});

			check(
				`Python (${service.protocol}) to TypeScript: the ${service.topic} of ${orderId}`,
				() => {
					const got = sent.find(
						(m) => (JSON.parse(m.body) as { orderId: string }).orderId === orderId
					);
					assert.ok(got, `${service.name} sent a reply`);
					const onWire = replies.find(
						(m) => m.headers.cloudEvents_id === got.headers.cloudEvents_id
					);
					assert.ok(onWire, 'the broker carried it');
					assert.deepEqual(
						onWire.headers,
						got.headers,
						'what an AMQP 1.0 reader sees is what was sent'
					);
					binding(got, service.topic, service.name, orderId);
					assert.equal(onWire.contentType, 'application/json');
					assert.equal(onWire.messageId, got.headers.cloudEvents_id);
					assert.equal(got.headers.traceparent, order.headers.traceparent, 'the trace goes on');
					// What the broker-kit subscriber printed after decoding and validating it.
					const line = ts.printed.find(
						(l) =>
							l.startsWith(`order ${orderId} ${service.verb} `) &&
							l.endsWith(`(event from "${service.name}", id ${got.headers.cloudEvents_id})`)
					);
					assert.ok(line, 'the subscriber handled it with the right source and id');
				}
			);
		}
	}
}

type Handled = {
	broker: string;
	topic: string;
	id: string;
	source: string;
	type: string;
	subject?: string;
	headers: Record<string, string>;
	payload: unknown;
};

/** The CloudEvents attributes of a recorded message, whatever the broker calls them. */
function attributesOf(m: { headers: Record<string, unknown>; content_type?: unknown }) {
	const attributes: Record<string, string> = {};
	for (const [name, value] of Object.entries(m.headers)) {
		const match = /^(?:ce-|cloudEvents[_:])(.+)$/.exec(name);
		// NATS and Redis headers are `ce-*`; only the NATS binding percent-encodes the values.
		if (match)
			attributes[match[1]!] = name.startsWith('ce-')
				? decodeURIComponent(String(value))
				: String(value);
		else if (name === 'content-type') attributes.datacontenttype ??= String(value);
		else if (name === 'traceparent') attributes.traceparent = String(value);
	}
	if (m.content_type) attributes.datacontenttype = String(m.content_type);
	return attributes;
}

/** NATS JetStream, Redis Streams and PostgreSQL, and the Go service on RabbitMQ. */
async function compareOthers() {
	const ts = (await file(`${out}/orders.json`).json()) as {
		traceId: string;
		raw: Record<string, Wire[]>;
		handled: Handled[];
		sent: Record<string, Array<{ orderId: string; id: string; subject: string }>>;
	};
	const read = async (name: string) =>
		(await file(`${out}/${name}.jsonl`).text())
			.split('\n')
			.filter(Boolean)
			.map((line) => JSON.parse(line) as Recorded);
	const rfc3339 = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$/;
	const traceparent = new RegExp(`^00-${ts.traceId}-[0-9a-f]{16}-0[01]$`);
	// What the orders service published on each broker: on RabbitMQ as the wire observer saw it.
	const orders: Record<string, Array<{ orderId: string; id: string; subject: string }>> = {
		...ts.sent,
		rabbitmq: ts.raw['order.placed']!.map((m) => ({
			orderId: (JSON.parse(m.body) as { orderId: string }).orderId,
			id: String(m.headers.cloudEvents_id),
			subject: String(m.headers.cloudEvents_subject)
		}))
	};
	const services = [
		{
			name: 'payments-rabbitmq',
			broker: 'rabbitmq',
			via: 'Go, amqp091-go and the SDK AMQP binding',
			reply: 'payment.captured',
			source: 'payments'
		},
		{
			name: 'shipping-nats',
			broker: 'nats',
			via: 'Python, nats-py',
			reply: 'shipment.created',
			source: 'shipping'
		},
		{
			name: 'payments-nats',
			broker: 'nats',
			via: 'Go, nats.go and the SDK NATS binding',
			reply: 'payment.captured',
			source: 'payments'
		},
		{
			name: 'shipping-redis',
			broker: 'redis',
			via: 'Python, redis-py',
			reply: 'shipment.created',
			source: 'shipping'
		},
		{
			name: 'payments-redis',
			broker: 'redis',
			via: 'Go, go-redis',
			reply: 'payment.captured',
			source: 'payments'
		}
	];

	for (const service of services) {
		const records = await read(service.name);
		const received = records.filter((m) => m.direction === 'received');
		const sent = records.filter((m) => m.direction === 'sent');
		const label = `${service.broker}, ${service.via}`;
		check(`${service.name}: both directions carried two messages`, () => {
			assert.equal(orders[service.broker]!.length, 2);
			assert.equal(received.length, 2);
			assert.equal(sent.length, 2);
		});
		for (const order of orders[service.broker]!) {
			check(`TypeScript to ${label}: ${order.orderId}`, () => {
				const got = received.find((m) => attributesOf(m).id === order.id);
				assert.ok(got, `${service.name} received the message with the id the bus returned`);
				const a = attributesOf(got);
				assert.equal(a.specversion, '1.0');
				assert.equal(a.type, 'order.placed');
				assert.equal(a.source, 'orders');
				assert.equal(a.subject, order.subject);
				assert.match(a.time!, rfc3339);
				assert.equal(a.datacontenttype, 'application/json');
				assert.match(a.traceparent!, traceparent);
				if (service.broker === 'nats') {
					// The binding's wire form: percent-encoded, the content type as an attribute.
					assert.equal(
						got.headers['ce-subject'],
						`${order.orderId}%20%C3%9Cn%C3%AF%20%22q%22%2050%25`
					);
					assert.equal(got.headers['ce-datacontenttype'], 'application/json');
					assert.equal(got.headers['content-type'], undefined);
				}
				assert.deepEqual(JSON.parse(got.body), {
					orderId: order.orderId,
					customer: 'ada@example.com',
					items: [{ sku: 'KB-87', quantity: 1 }]
				});
			});
			check(`${label} to TypeScript: the ${service.reply} of ${order.orderId}`, () => {
				const got = sent.find(
					(m) => (JSON.parse(m.body) as { orderId: string }).orderId === order.orderId
				);
				assert.ok(got, `${service.name} sent a reply`);
				const a = attributesOf(got);
				const handled = ts.handled.find((h) => h.broker === service.broker && h.id === a.id);
				assert.ok(handled, 'a broker-kit subscriber handled it, with the same id');
				assert.equal(handled.topic, service.reply);
				assert.equal(handled.type, service.reply);
				assert.equal(handled.source, service.source);
				assert.equal(handled.subject, order.subject);
				assert.match(handled.headers['ce-time']!, rfc3339);
				assert.equal(handled.headers['content-type'], 'application/json');
				assert.match(handled.headers.traceparent!, traceparent);
				const original = received.find((m) => attributesOf(m).id === order.id);
				assert.equal(
					handled.headers.traceparent,
					attributesOf(original!).traceparent,
					'the trace goes on'
				);
				assert.deepEqual(handled.payload, JSON.parse(got.body));
				if (service.broker === 'nats') {
					assert.equal(got.headers['ce-datacontenttype'], 'application/json');
					assert.equal(got.headers['content-type'], undefined);
					assert.match(
						got.headers['ce-subject']!,
						/%20%C3%9C/,
						'the reply subject is percent-encoded'
					);
				}
				if (service.broker === 'rabbitmq') {
					// The SDK's AMQP binding writes the other separator the binding allows.
					const onWire = ts.raw[service.reply]!.find((m) => m.headers['cloudEvents:id'] === a.id);
					assert.ok(onWire, 'the wire observer saw it with cloudEvents: application properties');
					assert.equal(onWire.contentType, 'application/json');
					assert.equal(onWire.messageId, a.id);
				}
			});
		}
	}

	const sql = (await file(`${out}/billing-postgres.jsonl`).text())
		.split('\n')
		.filter(Boolean)
		.map(
			(line) =>
				JSON.parse(line) as {
					topic: string;
					id: string;
					subject: string;
					traceparent: string;
					payload: unknown;
				}
		);
	for (const message of sql) {
		const kind =
			message.topic === 'email.send' ? 'job (broker_kit.enqueue)' : 'event (broker_kit.publish)';
		check(`Python (psycopg) to TypeScript over PostgreSQL: the ${message.topic} ${kind}`, () => {
			const handled = ts.handled.find((h) => h.broker === 'postgres' && h.id === message.id);
			assert.ok(
				handled,
				'a broker-kit worker or subscriber handled it, with the id the function returned'
			);
			assert.equal(handled.topic, message.topic);
			assert.equal(handled.type, message.topic);
			assert.equal(handled.source, 'billing');
			assert.equal(handled.subject, message.subject);
			assert.equal(handled.headers['ce-specversion'], '1.0');
			assert.match(handled.headers['ce-time']!, rfc3339);
			assert.equal(handled.headers['content-type'], 'application/json');
			assert.equal(handled.headers.traceparent, message.traceparent);
			assert.deepEqual(handled.payload, message.payload);
		});
	}
	check('PostgreSQL: one job and one event were sent', () => assert.equal(sql.length, 2));
}
