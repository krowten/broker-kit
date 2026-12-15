/**
 * AsyncAPI 3.0 document generator. Reads contracts and, given a driver, the driver's names; never
 * talks to a broker. Runtime-agnostic: no Bun or Node APIs.
 *
 * @module broker-kit/asyncapi
 */
import type { StandardJSONSchemaV1 } from '@standard-schema/spec';

import type { Contract } from '../contract.ts';
import type { ChannelDescription, Driver } from '../driver.ts';

import { JOB_GROUP } from '../core/bus.ts';
import { assertName, DEAD_LETTER_GROUP, deadLetterTopic } from '../driver.ts';
import { LIBRARY_HEADERS } from '../message.ts';

type JsonSchema = Record<string, unknown>;
type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** A contract with an explicit JSON Schema, used instead of converting the contract's schema. */
export type ContractEntry = {
	/** The job or event. */
	contract: Contract;
	/** JSON Schema of its payload, used as it is. */
	jsonSchema?: Record<string, unknown>;
};

/** Options of `generateAsyncApi` without a driver. */
export type AsyncApiOptions = {
	/** The document's `info`: the service's title, version and description. */
	info: { title: string; version: string; description?: string };
	/** Jobs and events. A bare contract or `{ contract, jsonSchema }` with an explicit schema. */
	contracts: Array<Contract | ContractEntry>;
	/**
	 * The event groups to describe, usually the ones this service owns; each one gets a `receive`
	 * operation. List other services' groups too to give them their queue or consumer names. Events
	 * only: a job has one fixed group, `default`, which always gets its operation, and a job here
	 * throws a `TypeError`.
	 */
	consumes?: Array<{ contract: Contract; group: string }>;
	/** The document's `servers`, by name. */
	servers?: Record<
		string,
		{ host: string; protocol: string; protocolVersion?: string; description?: string }
	>;
};

/**
 * With a driver, every channel gets the broker address and bindings the driver describes, every
 * `receive` operation its group's queue or consumer, and every server the driver's protocol.
 */
export type AsyncApiDriverOptions = Omit<AsyncApiOptions, 'servers'> & {
	/** A driver with `describe`: PostgreSQL, RabbitMQ, NATS or Redis. */
	driver: Driver;
	/** The document's `servers`, by name; the protocol comes from the driver. */
	servers?: Record<string, { host: string; description?: string }>;
};

/** An AsyncAPI 3.0 document as a plain object, ready for `JSON.stringify` or a YAML writer. */
export type AsyncApiDocument = { asyncapi: '3.0.0' } & Record<string, unknown>;

// AsyncAPI 3.0's default schema format is a JSON Schema draft-07 superset, so ask for draft-07.
const TARGET = 'draft-07';

const string = (extra: JsonSchema = {}): JsonSchema => ({ type: 'string', ...extra });

const CLOUD_EVENTS_HEADERS = (topic: string): JsonSchema => ({
	type: 'object',
	required: ['ce-specversion', 'ce-id', 'ce-source', 'ce-type', 'content-type'],
	properties: {
		'ce-specversion': string({ const: '1.0' }),
		'ce-id': string({ description: 'Unique message id (UUIDv7).' }),
		'ce-source': string({ description: 'Who sent the message.' }),
		'ce-type': string({ const: topic }),
		'ce-time': string({ format: 'date-time', description: 'When the message was created.' }),
		'ce-subject': string({ description: 'What the message is about.' }),
		'content-type': string({ const: 'application/json' }),
		traceparent: string({ description: 'W3C Trace Context.' }),
		tracestate: string({ description: 'W3C Trace Context vendor data.' }),
		[LIBRARY_HEADERS.requeuedFrom]: string({
			description: 'On a dead letter sent back by requeue: the ce-id of the dead letter.'
		})
	}
});

const DEAD_LETTER_HEADERS = {
	[LIBRARY_HEADERS.deadLetterReason]: string({
		enum: ['invalid-message', 'non-retryable', 'max-attempts']
	}),
	[LIBRARY_HEADERS.deadLetterError]: string({ description: 'The error message, at most 1 KiB.' }),
	[LIBRARY_HEADERS.deadLetterAttempts]: string({ description: 'The attempt that failed.' }),
	[LIBRARY_HEADERS.deadLetterGroup]: string({ description: 'The group the message failed in.' }),
	[LIBRARY_HEADERS.deadLetterAt]: string({ format: 'date-time' })
};

/** The header schema under the names a backend uses on the wire. */
function wireHeaders(schema: JsonSchema, rename?: (name: string) => string | null): JsonSchema {
	if (!rename) return schema;
	const properties = Object.entries(schema.properties as Record<string, JsonSchema>).flatMap(
		([name, value]) => {
			const wire = rename(name);
			return wire === null ? [] : [[wire, value] as const];
		}
	);
	const required = (schema.required as string[]).map(rename).filter((name) => name !== null);
	return { ...schema, properties: Object.fromEntries(properties), required };
}

const nameOf = (contract: Contract) => (contract.kind === 'job' ? contract.name : contract.type);

function payloadSchema(contract: Contract, override: JsonSchema | undefined): JsonSchema {
	if (override) return override;
	const converter = (contract.schema as unknown as Partial<StandardJSONSchemaV1>)['~standard']
		?.jsonSchema;
	if (!converter) {
		throw new TypeError(
			`Contract "${nameOf(contract)}": its schema does not implement Standard JSON Schema ` +
				`(\`~standard.jsonSchema\`). Use a library that does (Zod 4.2+, ArkType, TypeBox via ` +
				`typebox-standard-schema, Valibot wrapped with toStandardJsonSchema), or pass ` +
				`\`{ contract, jsonSchema }\` in \`contracts\`.`
		);
	}
	// The sender puts the schema's output on the wire: defaults filled in, transforms applied.
	return converter.output({ target: TARGET });
}

/** Recursively sorts object keys so the same input always serialises to the same text. */
function sortKeys(value: unknown, parents: object[] = []): Json {
	// What JSON.stringify would write for a date, not the {} of its own (empty) keys.
	if (value instanceof Date) return value.toJSON();
	if (value && typeof value === 'object') {
		// A cycle in a jsonSchema or info passed in: a clear error instead of a stack overflow.
		if (parents.includes(value)) throw new TypeError('The document would contain a cycle');
		const inside = [...parents, value];
		if (Array.isArray(value)) return value.map((item) => sortKeys(item, inside));
		return Object.fromEntries(
			Object.entries(value)
				.filter(([, v]) => v !== undefined)
				.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
				.map(([k, v]) => [k, sortKeys(v, inside)])
		);
	}
	return value as Json;
}

const pointer = (...parts: string[]) =>
	`#/${parts.map((p) => p.replaceAll('~', '~0').replaceAll('/', '~1')).join('/')}`;

/**
 * Builds an AsyncAPI 3.0 document from job and event definitions: one channel per topic, a
 * `send` operation for each contract and a `receive` operation per consumed group. With `driver`
 * it also fills in the broker addresses and bindings, and returns a promise.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/asyncapi/generate.ts#asyncapi-generate -->
 * ```ts
 * import { writeFile } from 'node:fs/promises';
 *
 * import { generateAsyncApi } from 'broker-kit/asyncapi';
 *
 * import { orderPlaced, sendEmail } from './contracts.ts';
 *
 * const document = generateAsyncApi({
 * 	info: { title: 'Shop', version: '1.0.0' },
 * 	servers: { main: { host: 'localhost:5432', protocol: 'postgres' } },
 * 	contracts: [sendEmail, orderPlaced],
 * 	// The event groups this service owns.
 * 	consumes: [{ contract: orderPlaced, group: 'billing' }]
 * });
 *
 * await writeFile('asyncapi.json', JSON.stringify(document, null, 2));
 * ```
 */
export function generateAsyncApi(options: AsyncApiOptions): AsyncApiDocument;
export function generateAsyncApi(options: AsyncApiDriverOptions): Promise<AsyncApiDocument>;
export function generateAsyncApi(
	options: AsyncApiOptions | AsyncApiDriverOptions
): AsyncApiDocument | Promise<AsyncApiDocument> {
	return 'driver' in options ? withDriver(options) : build(options);
}

async function withDriver(options: AsyncApiDriverOptions): Promise<AsyncApiDocument> {
	const { driver, servers, ...rest } = options;
	check(rest);
	if (!driver.describe) {
		throw new TypeError(
			`The ${driver.name} driver does not describe its broker names (it has no \`describe\`)`
		);
	}
	const key = (topic: string, group?: string) =>
		group === undefined ? topic : `${topic} ${group}`;
	const described = new Map<string, ChannelDescription>();
	for (const { topic, group } of plan(rest)) {
		if (!described.has(key(topic, group))) {
			described.set(key(topic, group), await driver.describe(topic, group));
		}
	}
	const [first] = described.values();
	if (servers && !first) throw new TypeError('servers: no contract to learn the protocol from');
	const protocol = first && {
		protocol: first.protocol,
		...(first.protocolVersion !== undefined && { protocolVersion: first.protocolVersion })
	};
	return build(
		{
			...rest,
			...(servers && {
				servers: Object.fromEntries(
					Object.entries(servers).map(([name, server]) => [name, { ...server, ...protocol! }])
				)
			})
		},
		(topic, group) => described.get(key(topic, group))
	);
}

/** Throws on what would make a wrong document, before anything is built or described. */
function check({ contracts, consumes = [] }: Omit<AsyncApiOptions, 'info' | 'servers'>) {
	const topics = new Map<string, Contract>();
	for (const { contract } of entriesOf(contracts)) {
		// A second contract on a topic would silently replace the first one's channel and message.
		if ((topics.get(contract.topic) ?? contract) !== contract) {
			throw new TypeError(`contracts: two contracts share the topic "${contract.topic}"`);
		}
		topics.set(contract.topic, contract);
	}
	const known = new Set(entriesOf(contracts).map((e) => e.contract));
	for (const { contract, group } of consumes) {
		if (!known.has(contract)) {
			throw new TypeError(`consumes: "${nameOf(contract)}" is missing from \`contracts\``);
		}
		if (contract.kind === 'job') {
			throw new TypeError(`consumes: "${nameOf(contract)}" is a job; jobs have one fixed group`);
		}
		assertName('group', group);
		if (group === DEAD_LETTER_GROUP) {
			throw new TypeError(
				`consumes: "${DEAD_LETTER_GROUP}" is the group of dead-letter topics, not one of "${nameOf(contract)}"`
			);
		}
	}
}

const entriesOf = (contracts: AsyncApiOptions['contracts']) =>
	contracts.map((c) => ('contract' in c ? c : { contract: c }) as ContractEntry);

const groupsOf = (contract: Contract, consumes: NonNullable<AsyncApiOptions['consumes']>) =>
	contract.kind === 'job'
		? [JOB_GROUP]
		: consumes.filter((c) => c.contract === contract).map((c) => c.group);

/** Every topic (channel) and every (topic, group) pair (receive operation) the document has. */
function plan({ contracts, consumes = [] }: Omit<AsyncApiOptions, 'info' | 'servers'>) {
	const items: Array<{ topic: string; group?: string }> = [];
	for (const { contract } of entriesOf(contracts)) {
		items.push({ topic: contract.topic });
		for (const group of groupsOf(contract, consumes)) {
			items.push(
				{ topic: contract.topic, group },
				{ topic: deadLetterTopic(contract.topic, group) }
			);
		}
	}
	return items;
}

function build(
	options: AsyncApiOptions,
	describe: (topic: string, group?: string) => ChannelDescription | undefined = () => undefined
): AsyncApiDocument {
	const { info, contracts, consumes = [], servers } = options;
	check(options);
	const channels: Record<string, unknown> = {};
	const messages: Record<string, unknown> = {};
	const operations: Record<string, unknown> = {};

	const entries = entriesOf(contracts);

	for (const { contract, jsonSchema } of entries) {
		const { topic, description } = contract;
		const payload = payloadSchema(contract, jsonSchema);
		const base = {
			payload,
			contentType: 'application/json',
			...(description !== undefined && { description })
		};
		const addChannel = (name: string, message: JsonSchema) => {
			const described = describe(name);
			const headers = wireHeaders(message.headers as JsonSchema, described?.headerName);
			messages[name] = { ...message, headers };
			channels[name] = {
				...described?.channel,
				address: described?.address ?? name,
				messages: { [name]: { $ref: pointer('components', 'messages', name) } }
			};
		};
		const operate = (id: string, action: 'send' | 'receive', name: string, group?: string) => {
			operations[id] = {
				...(group !== undefined && describe(name, group)?.receive),
				action,
				channel: { $ref: pointer('channels', name) },
				messages: [{ $ref: pointer('channels', name, 'messages', name) }]
			};
		};
		const headers = CLOUD_EVENTS_HEADERS(topic);

		addChannel(topic, { ...base, headers });
		operate(`${topic}.send`, 'send', topic);

		for (const group of groupsOf(contract, consumes)) {
			operate(`${topic}.${group}.receive`, 'receive', topic, group);
			const dead = deadLetterTopic(topic, group);
			addChannel(dead, {
				...base,
				headers: {
					...headers,
					properties: {
						...(headers.properties as JsonSchema),
						...DEAD_LETTER_HEADERS
					},
					// Not the CloudEvents attributes: a letter with reason invalid-message is often there
					// because it lacked them.
					required: [
						LIBRARY_HEADERS.deadLetterReason,
						LIBRARY_HEADERS.deadLetterError,
						LIBRARY_HEADERS.deadLetterAttempts,
						LIBRARY_HEADERS.deadLetterGroup,
						LIBRARY_HEADERS.deadLetterAt
					]
				},
				description: `Dead letters of "${topic}" from group "${group}", read by group "${DEAD_LETTER_GROUP}". A letter with reason invalid-message holds the headers and body as they were received, which may match neither schema.`
			});
		}
	}

	return sortKeys({
		asyncapi: '3.0.0',
		info,
		...(servers && { servers }),
		channels,
		operations,
		components: { messages }
	}) as AsyncApiDocument;
}
