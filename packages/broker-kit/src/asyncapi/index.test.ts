import type { NatsConnection } from '@nats-io/transport-node';

import type { Driver } from '../driver.ts';

import { describe, expect, test } from 'bun:test';
import { Parser } from '@asyncapi/parser';
import { Type } from 'typebox-standard-schema';
import { z } from 'zod';

import { defineEvent, defineJob } from '../contract.ts';
import { memory } from '../drivers/memory/index.ts';
import { nats } from '../drivers/nats/index.ts';
import { postgres } from '../drivers/postgres/index.ts';
import { rabbitmq } from '../drivers/rabbitmq/index.ts';
import { redis } from '../drivers/redis/index.ts';
import { generateAsyncApi } from './index.ts';

const sendEmail = defineJob({
	name: 'email.send',
	description: 'Send a transactional email.',
	schema: z.object({ to: z.string(), subject: z.string().optional() })
});
const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: Type.Object({ orderId: Type.String() })
});
const legacy = defineEvent({
	type: 'legacy.thing',
	schema: { '~standard': { version: 1, vendor: 'x', validate: () => ({ value: 1 }) } }
});

const build = () =>
	generateAsyncApi({
		info: { title: 'Shop', version: '1.0.0' },
		servers: { main: { host: 'localhost:5432', protocol: 'postgres' } },
		contracts: [sendEmail, orderPlaced, { contract: legacy, jsonSchema: { type: 'object' } }],
		consumes: [
			{ contract: orderPlaced, group: 'billing' },
			{ contract: orderPlaced, group: 'mailer' }
		]
	});

describe('generateAsyncApi', () => {
	test('creates channels and dead-letter channels', () => {
		const doc = build() as any;
		expect(Object.keys(doc.channels)).toEqual([
			'email.send',
			'email.send.default.dlq',
			'legacy.thing',
			'order.placed',
			'order.placed.billing.dlq',
			'order.placed.mailer.dlq'
		]);
		const message = doc.components.messages['email.send'];
		expect(message.payload.properties.to.type).toBe('string');
		expect(message.headers.properties['ce-type'].const).toBe('email.send');
		expect(message.description).toBe('Send a transactional email.');
		expect(doc.components.messages['legacy.thing'].payload).toEqual({ type: 'object' });
		expect(doc.components.messages['order.placed.billing.dlq'].headers.properties).toHaveProperty(
			'bk-dead-letter-reason'
		);
	});

	test('describes the payload as the sender puts it on the wire, defaults filled in', () => {
		const retried = defineJob({
			name: 'email.retried',
			schema: z.object({ to: z.string(), retries: z.number().default(0) })
		});
		const doc = generateAsyncApi({
			info: { title: 'Shop', version: '1.0.0' },
			contracts: [retried]
		}) as any;
		expect(doc.components.messages['email.retried'].payload.required).toEqual(['to', 'retries']);
	});

	test('creates send and receive operations', () => {
		const ops = (build() as any).operations;
		const actions = Object.fromEntries(Object.entries<any>(ops).map(([k, v]) => [k, v.action]));
		expect(actions).toEqual({
			'email.send.default.receive': 'receive',
			'email.send.send': 'send',
			'legacy.thing.send': 'send',
			'order.placed.billing.receive': 'receive',
			'order.placed.mailer.receive': 'receive',
			'order.placed.send': 'send'
		});
	});

	test('is deterministic', () => {
		expect(JSON.stringify(build())).toBe(JSON.stringify(build()));
	});

	test('passes the AsyncAPI parser', async () => {
		const diagnostics = await new Parser().validate(JSON.stringify(build()));
		const errors = diagnostics.filter((d) => d.severity === 0);
		expect(errors).toEqual([]);
		for (const d of diagnostics) console.warn('asyncapi diagnostic', d.severity, d.code, d.message);
	});

	test('names the contract when the schema has no Standard JSON Schema', () => {
		expect(() =>
			generateAsyncApi({ info: { title: 't', version: '1' }, contracts: [legacy] })
		).toThrow(/"legacy\.thing".*jsonSchema/s);
	});

	test('consumes names a contract that is missing from contracts', () => {
		expect(() =>
			generateAsyncApi({
				info: { title: 'Shop', version: '1.0.0' },
				contracts: [sendEmail],
				consumes: [{ contract: orderPlaced, group: 'billing' }]
			})
		).toThrow(/order\.placed.*missing from `contracts`/);
	});

	test('refuses two contracts on one topic, and groups no driver could create', () => {
		const info = { title: 'Shop', version: '1.0.0' };
		const again = defineEvent({ type: 'order.placed', schema: z.object({}) });
		expect(() => generateAsyncApi({ info, contracts: [orderPlaced, again] })).toThrow(
			/two contracts share the topic "order\.placed"/
		);
		// The same contract twice describes the same channel twice.
		expect(generateAsyncApi({ info, contracts: [orderPlaced, orderPlaced] })).toEqual(
			generateAsyncApi({ info, contracts: [orderPlaced] })
		);
		for (const [group, error] of [
			['Bad.Group', /Invalid group name/],
			['dlq', /"dlq" is the group of dead-letter topics/]
		] as const) {
			expect(() =>
				generateAsyncApi({
					info,
					contracts: [orderPlaced],
					consumes: [{ contract: orderPlaced, group }]
				})
			).toThrow(error);
		}
	});

	test('dead-letter channels require their own headers, not the ones an invalid message lacked', () => {
		const headers = (build() as any).components.messages['order.placed.billing.dlq'].headers;
		expect(headers.required).not.toContain('ce-id');
		expect(headers.required).toContain('bk-dead-letter-reason');
		expect(headers.properties).toHaveProperty('bk-requeued-from');
	});

	test('writes a date as JSON does, and names a cycle instead of overflowing the stack', () => {
		const at = new Date('2026-12-11T00:00:00.000Z');
		const doc = generateAsyncApi({
			info: { title: 'Shop', version: '1.0.0' },
			contracts: [{ contract: legacy, jsonSchema: { type: 'string', default: at } }]
		}) as any;
		expect(doc.components.messages['legacy.thing'].payload.default).toBe(at.toJSON());
		const cyclic: Record<string, unknown> = { type: 'object' };
		cyclic.self = cyclic;
		expect(() =>
			generateAsyncApi({
				info: { title: 'Shop', version: '1.0.0' },
				contracts: [{ contract: legacy, jsonSchema: cyclic }]
			})
		).toThrow(/cycle/);
	});

	test('consumes rejects a job, which has one fixed group', () => {
		expect(() =>
			generateAsyncApi({
				info: { title: 'Shop', version: '1.0.0' },
				contracts: [sendEmail],
				consumes: [{ contract: sendEmail, group: 'billing' }]
			})
		).toThrow(/email\.send.*is a job/);
	});
});

// `describe` talks to no broker, so the drivers get clients that fail on any call.
const unused = () => {
	throw new Error('describe must not talk to the broker');
};
const drivers: Record<string, () => Driver> = {
	rabbitmq: () => rabbitmq({ connect: unused }),
	nats: () => nats({ connection: { info: undefined } as unknown as NatsConnection }),
	redis: () => redis({ client: { sendCommand: unused, duplicate: unused } }),
	'redis cluster': () => redis({ client: { sendCommand: unused, getNodeClientForKey: unused } }),
	postgres: () => postgres({ pool: { query: unused, connect: unused } })
};

const shop = {
	info: { title: 'Shop', version: '1.0.0' },
	servers: { main: { host: 'localhost' } },
	contracts: [sendEmail, orderPlaced, { contract: legacy, jsonSchema: { type: 'object' } }],
	consumes: [
		{ contract: orderPlaced, group: 'billing' },
		{ contract: orderPlaced, group: 'mail_out' }
	]
};
const withDriver = (driver: Driver) => generateAsyncApi({ driver, ...shop });

describe('generateAsyncApi with a driver', () => {
	test('fills in the addresses, bindings, groups and protocol of each broker', async () => {
		const pick = (doc: any) => ({
			server: doc.servers.main,
			channel: doc.channels['order.placed'],
			dlq: doc.channels['order.placed.mail_out.dlq'].address,
			receive: doc.operations['order.placed.mail_out.receive'],
			send: doc.operations['order.placed.send']
		});
		const without = (o: any) => {
			const { messages, channel, ...rest } = o;
			return rest;
		};
		const docs: Record<string, any> = {};
		for (const [name, create] of Object.entries(drivers)) {
			const doc = pick(await withDriver(create()));
			docs[name] = {
				...doc,
				channel: without(doc.channel),
				receive: without(doc.receive),
				send: without(doc.send)
			};
		}
		expect(docs).toEqual({
			rabbitmq: {
				server: { host: 'localhost', protocol: 'amqp', protocolVersion: '1.0' },
				channel: {
					address: '/exchanges/bk.order.placed',
					bindings: {
						amqp: {
							bindingVersion: '0.3.0',
							exchange: {
								autoDelete: false,
								durable: true,
								name: 'bk.order.placed',
								type: 'fanout'
							},
							is: 'routingKey'
						}
					}
				},
				dlq: '/exchanges/bk.order.placed.mail_out.dlq',
				receive: {
					action: 'receive',
					'x-amqp-queue': {
						address: '/queues/bk.order.placed%3Amail_out',
						name: 'bk.order.placed:mail_out'
					}
				},
				send: { action: 'send' }
			},
			nats: {
				server: { host: 'localhost', protocol: 'nats' },
				channel: { address: 'bk.order_pplaced', 'x-nats-stream': 'bk_order_pplaced' },
				dlq: 'bk.order_pplaced_pmail_uout_pdlq',
				receive: {
					action: 'receive',
					'x-nats-consumer': {
						filterSubjects: ['bk.order_pplaced', 'bk.order_pplaced.g.mail_uout'],
						name: 'mail_uout'
					}
				},
				send: { action: 'send' }
			},
			redis: {
				server: { host: 'localhost', protocol: 'redis' },
				channel: { address: 'bk:{order.placed}:stream' },
				dlq: 'bk:{order.placed.mail_out.dlq}:stream',
				receive: {
					action: 'receive',
					'x-redis-group': {
						name: 'mail_out',
						streams: ['bk:{order.placed}:stream', 'bk:{order.placed}:g:mail_out:stream']
					}
				},
				send: { action: 'send' }
			},
			// A dead-letter topic shares its source topic's hash tag on a cluster.
			'redis cluster': {
				server: { host: 'localhost', protocol: 'redis' },
				channel: { address: 'bk:{order.placed}:stream' },
				dlq: 'bk:{order.placed}:order.placed.mail_out.dlq:stream',
				receive: {
					action: 'receive',
					'x-redis-group': {
						name: 'mail_out',
						streams: ['bk:{order.placed}:stream', 'bk:{order.placed}:g:mail_out:stream']
					}
				},
				send: { action: 'send' }
			},
			postgres: {
				server: { host: 'localhost', protocol: 'postgres' },
				channel: { address: 'order.placed', 'x-postgres-schema': 'broker_kit' },
				dlq: 'order.placed.mail_out.dlq',
				receive: { action: 'receive' },
				send: { action: 'send' }
			}
		});
	});

	test('header schemas use the names each broker puts on the wire', async () => {
		const names = (doc: any, message: string) => {
			const { properties, required } = doc.components.messages[message].headers;
			return { properties: Object.keys(properties).sort(), required: [...required].sort() };
		};
		// Without a driver: the library's names.
		const { servers: _, ...plain } = shop;
		const library = names(generateAsyncApi(plain), 'order.placed');
		const dlqLibrary = names(generateAsyncApi(plain), 'order.placed.mail_out.dlq');
		const docs: Record<string, unknown> = {};
		for (const [name, create] of Object.entries(drivers)) {
			const doc = await withDriver(create());
			docs[name] = [names(doc, 'order.placed'), names(doc, 'order.placed.mail_out.dlq')];
		}
		const deadLetter = [
			'bk-dead-letter-at',
			'bk-dead-letter-attempts',
			'bk-dead-letter-error',
			'bk-dead-letter-group',
			'bk-dead-letter-reason'
		];
		const amqp = [
			'bk-requeued-from',
			'cloudEvents_id',
			'cloudEvents_source',
			'cloudEvents_specversion',
			'cloudEvents_subject',
			'cloudEvents_time',
			'cloudEvents_type',
			'traceparent',
			'tracestate'
		];
		const natsNames = library.properties
			.map((n) => (n === 'content-type' ? 'ce-datacontenttype' : n))
			.sort();
		expect(docs).toEqual({
			// The content type is the AMQP property, dead-letter fields are message annotations.
			rabbitmq: [
				{
					properties: amqp,
					required: [
						'cloudEvents_id',
						'cloudEvents_source',
						'cloudEvents_specversion',
						'cloudEvents_type'
					]
				},
				{
					properties: [...amqp, ...deadLetter.map((n) => `x-opt-${n}`)].sort(),
					required: deadLetter.map((n) => `x-opt-${n}`)
				}
			],
			nats: [
				{
					properties: natsNames,
					required: library.required
						.map((n) => (n === 'content-type' ? 'ce-datacontenttype' : n))
						.sort()
				},
				{ properties: [...natsNames, ...deadLetter].sort(), required: deadLetter }
			],
			redis: [library, dlqLibrary],
			'redis cluster': [library, dlqLibrary],
			postgres: [library, dlqLibrary]
		});
	});

	test('a job gets its default group, and a long NATS name its hash', async () => {
		const doc = (await withDriver(drivers.nats!())) as any;
		expect(doc.operations['email.send.default.receive']['x-nats-consumer'].name).toBe('default');
		const long = defineEvent({ type: `${'a.'.repeat(49)}z`, schema: orderPlaced.schema });
		const named = (await generateAsyncApi({
			driver: drivers.nats!(),
			info: { title: 't', version: '1' },
			contracts: [long]
		})) as any;
		expect(named.channels[long.topic].address).toMatch(/^bk\.(a_p){20}_h[0-9a-f]{24}$/);
	});

	test('every document passes the AsyncAPI parser', async () => {
		for (const [name, create] of Object.entries(drivers)) {
			const diagnostics = await new Parser().validate(JSON.stringify(await withDriver(create())));
			expect({ name, errors: diagnostics.filter((d) => d.severity === 0) }).toEqual({
				name,
				errors: []
			});
		}
	});

	test('a driver without describe is refused, not ignored', async () => {
		await expect(
			generateAsyncApi({
				driver: memory(),
				info: { title: 't', version: '1' },
				contracts: [sendEmail]
			})
		).rejects.toThrow(/memory driver does not describe/);
	});

	test('rejects invalid names like the driver does', async () => {
		await expect(
			generateAsyncApi({
				driver: drivers.rabbitmq!(),
				info: { title: 't', version: '1' },
				contracts: [orderPlaced],
				consumes: [{ contract: orderPlaced, group: 'Bad.Group' }]
			})
		).rejects.toThrow(/Invalid group name/);
	});
});
