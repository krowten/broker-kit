/**
 * Message contracts: a name and a Standard Schema for the payload. Contracts are plain objects so
 * that tooling (the AsyncAPI generator) can read them without running anything.
 */
import type { StandardSchemaV1 } from '@standard-schema/spec';

import { assertName } from './driver.ts';

/** A background job: one message, handled once by the workers of one group. */
export type JobContract<S extends StandardSchemaV1 = StandardSchemaV1> = {
	readonly kind: 'job';
	/** The job name, also its CloudEvents `type`. */
	readonly name: string;
	/** Topic the job travels on; equal to `name`. */
	readonly topic: string;
	/** Standard Schema the payload must pass, on send and on receive. */
	readonly schema: S;
	/** Shown in the AsyncAPI document. */
	readonly description?: string;
};

/** An event: one message, delivered to every subscribed group. */
export type EventContract<S extends StandardSchemaV1 = StandardSchemaV1> = {
	readonly kind: 'event';
	/** The event type, its CloudEvents `type`. */
	readonly type: string;
	/** Topic the event travels on; equal to `type`. */
	readonly topic: string;
	/** Standard Schema the payload must pass, on send and on receive. */
	readonly schema: S;
	/** Shown in the AsyncAPI document. */
	readonly description?: string;
};

/** A job or an event: what `enqueue`, `publish`, `work` and `subscribe` take. */
export type Contract<S extends StandardSchemaV1 = StandardSchemaV1> =
	JobContract<S> | EventContract<S>;

/**
 * A topic a contract may declare: a valid name of at most 100 characters that does not end in
 * `.dlq`, the suffix of dead-letter topics, so it can never collide with one.
 */
function assertContractTopic(name: string): void {
	assertName('topic', name);
	if (name.length > 100) {
		throw new TypeError(`Invalid topic name "${name}": at most 100 characters`);
	}
	if (name.endsWith('.dlq')) {
		throw new TypeError(`Invalid topic name "${name}": ".dlq" ends dead-letter topic names`);
	}
}

/** What the sender passes: the schema's input type. */
export type PayloadInput<C extends Contract> = StandardSchemaV1.InferInput<C['schema']>;

/** What the handler receives: the schema's output type. */
export type PayloadOutput<C extends Contract> = StandardSchemaV1.InferOutput<C['schema']>;

/**
 * Declares a background job: a topic name and the schema its payload must pass. Workers and
 * producers share this definition, so both ends check the same contract.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/jobs.ts#jobs-define -->
 * ```ts
 * import { defineJob } from 'broker-kit';
 *
 * const sendEmail = defineJob({
 * 	name: 'email.send',
 * 	schema: z.object({ to: z.email(), template: z.string(), retries: z.number().default(0) }),
 * 	description: 'Send a transactional email'
 * });
 * ```
 */
export function defineJob<S extends StandardSchemaV1>(definition: {
	name: string;
	schema: S;
	description?: string;
}): JobContract<S> {
	const { name, schema, description } = definition;
	assertContractTopic(name);
	return {
		kind: 'job',
		name,
		topic: name,
		schema,
		...(description !== undefined && { description })
	};
}

/**
 * Declares an event that every subscribed group receives once. `type` is the CloudEvents type
 * and the topic name.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/events.ts#events-define -->
 * ```ts
 * import { defineEvent } from 'broker-kit';
 *
 * export const orderPlaced = defineEvent({
 * 	type: 'order.placed',
 * 	schema: z.object({ orderId: z.string(), total: z.number() }),
 * 	description: 'A customer placed an order'
 * });
 * ```
 */
export function defineEvent<S extends StandardSchemaV1>(definition: {
	type: string;
	schema: S;
	description?: string;
}): EventContract<S> {
	const { type, schema, description } = definition;
	assertContractTopic(type);
	return {
		kind: 'event',
		type,
		topic: type,
		schema,
		...(description !== undefined && { description })
	};
}
