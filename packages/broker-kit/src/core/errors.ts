import type { StandardSchemaV1 } from '@standard-schema/spec';

/**
 * Throw from a handler to dead-letter the message at once, without retries.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/retries.ts#retries-non-retryable -->
 * ```ts
 * import { NonRetryableError } from 'broker-kit';
 *
 * bus.work(chargeCard, async (payload) => {
 * 	const result = await payments.charge(payload);
 * 	if (result.declined) throw new NonRetryableError(`Card declined: ${result.code}`);
 * });
 * ```
 */
export class NonRetryableError extends Error {
	override name = 'NonRetryableError';
}

/**
 * A payload failed its contract's schema. Thrown by `enqueue`, `publish` and `prepare` before
 * anything is sent; a consumer dead-letters such a message with reason `invalid-message`.
 */
export class ValidationError extends Error {
	override name = 'ValidationError';
	/** The schema library's issues, each with a `message` and an optional `path`. */
	readonly issues: ReadonlyArray<StandardSchemaV1.Issue>;

	constructor(topic: string, issues: ReadonlyArray<StandardSchemaV1.Issue>) {
		const details = issues
			.map((issue) => {
				const path = issue.path
					?.map((segment) =>
						String(segment !== null && typeof segment === 'object' ? segment.key : segment)
					)
					.join('.');
				return path ? `${path}: ${issue.message}` : issue.message;
			})
			.join('; ');
		super(`Invalid payload for "${topic}": ${details}`);
		this.issues = issues;
	}
}

/**
 * One delivery took longer than `timeoutMs`: an async schema, consume middleware and the handler
 * together. The bus aborts `ctx.signal` and counts the attempt as failed with this error: retried,
 * or dead-lettered with reason `max-attempts`.
 */
export class HandlerTimeoutError extends Error {
	override name = 'HandlerTimeoutError';
}

/** Validates `value` against a Standard Schema; throws `ValidationError`. */
export async function validate<S extends StandardSchemaV1>(
	topic: string,
	schema: S,
	value: unknown
): Promise<StandardSchemaV1.InferOutput<S>> {
	const result = await schema['~standard'].validate(value);
	if (result.issues) throw new ValidationError(topic, result.issues);
	return result.value as StandardSchemaV1.InferOutput<S>;
}
