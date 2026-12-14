/**
 * The bus: sends jobs and events, runs workers and subscribers on top of a driver. Envelopes,
 * validation, retry decisions, dead letters, middleware and tracing live here; the driver only
 * moves bytes.
 */
import type { Attributes } from '@opentelemetry/api';

import type {
	Contract,
	EventContract,
	JobContract,
	PayloadInput,
	PayloadOutput
} from '../contract.ts';
import type { Delivery, Driver, Headers, OutboundMessage, QueueStats } from '../driver.ts';
import type { DecodedMessage, Envelope } from '../message.ts';
import type {
	Consumer,
	ConsumerErrorHandler,
	ConsumerOptions,
	ResolvedConsumerOptions
} from './consumer.ts';
import type { ConsumeContext, Middleware, PublishContext } from './middleware.ts';
import type { ProducerOperation } from './telemetry.ts';

import { context } from '@opentelemetry/api';

import { assertName, DEAD_LETTER_GROUP, deadLetterTopic } from '../driver.ts';
import {
	assertHeaders,
	assertText,
	decode,
	encodeBody,
	envelopeHeaders,
	HEADER_PREFIX,
	LIBRARY_HEADERS,
	messageSize,
	oneLine,
	safeHeaders,
	uuidv7
} from '../message.ts';
import {
	MAX_TIMER_MS,
	resolveConsumerOptions,
	runWithTimeout,
	startConsumer,
	untilAborted
} from './consumer.ts';
import { NonRetryableError, validate } from './errors.ts';
import { compose } from './middleware.ts';
import { ATTR, startConsumerSpan, startProducerSpan } from './telemetry.ts';

/** The group every worker of a job belongs to. Producers declare it too, so no job is lost. */
export const JOB_GROUP = 'default';

/** Options of `createBus`. */
export type BusOptions = {
	/** The backend: `memory()`, `postgres(...)`, `rabbitmq(...)`, `nats(...)` or `redis(...)`. */
	driver: Driver;
	/** CloudEvents `source` of messages sent by this bus. Default `broker-kit`. */
	source?: string;
	/** Outermost first. */
	middleware?: Middleware[];
	/**
	 * How long `close()` waits for running handlers before aborting them, ms. Default 30 000.
	 * `close()` resolves at most 5 s after that even when the broker no longer answers.
	 */
	shutdownTimeoutMs?: number;
	/**
	 * Called for consumer errors the bus recovers from: a failed delivery stream (the consumer
	 * reconnects with backoff) or a failed settle call. Default: `console.error`. If it throws, the
	 * consumer stops and its `done` rejects.
	 */
	onError?: ConsumerErrorHandler;
};

/** Options of `enqueue`, `publish` and `prepare`. `delayMs` and `at` exclude each other. */
export type SendOptions = {
	/** Deliver no earlier than this many ms from now. */
	delayMs?: number;
	/** Deliver no earlier than this moment (a Date or epoch ms). */
	at?: Date | number;
	/** Drop a second message with the same key within the driver's dedup window. */
	dedupKey?: string;
	/** CloudEvents `subject`. */
	subject?: string;
};

/** The second argument of a handler: everything about the delivery besides the payload. */
export type HandlerContext = {
	/** Message id as delivered by the driver. */
	id: string;
	/** 1 for the first delivery of this message to this group. */
	attempt: number;
	/** The worker's `maxAttempts`: on `attempt === maxAttempts` a failure dead-letters the message. */
	maxAttempts: number;
	/** Every header of the message as received, `ce-*` and `traceparent` included. */
	headers: Headers;
	/** The CloudEvents envelope. */
	event: Envelope;
	/** Aborts when `timeoutMs` or the time for shutdown runs out. */
	signal: AbortSignal;
};

/** Handles one delivery. Returning acknowledges it; throwing retries it or dead-letters it. */
export type Handler<P> = (payload: P, ctx: HandlerContext) => Promise<void> | void;

/**
 * Why a message was dead-lettered: its envelope, body or payload was invalid, the handler threw
 * `NonRetryableError`, or it used up `maxAttempts`.
 */
export type DeadLetterReason = 'invalid-message' | 'non-retryable' | 'max-attempts';

/** A dead-lettered message. Its payload may be invalid, so the body is not decoded. */
export type DeadLetter = {
	/** The original message id (`ce-id`). */
	id: string;
	/** The original headers plus the `bk-dead-letter-*` ones. */
	headers: Headers;
	/** The original body, not decoded: parse it yourself, it may be why the message is here. */
	body: Uint8Array;
	/** A `DeadLetterReason`, from `bk-dead-letter-reason`; undefined when the header is missing. */
	reason: string | undefined;
	/**
	 * The error message of the failed attempt on one line (line breaks become spaces), cut to
	 * 1 KiB (`bk-dead-letter-error`).
	 */
	error: string | undefined;
	/** The attempt that failed (`bk-dead-letter-attempts`). */
	attempts: number | undefined;
	/** The group the message failed in (`bk-dead-letter-group`). */
	group: string | undefined;
	/** When it was dead-lettered (`bk-dead-letter-at`). */
	at: Date | undefined;
};

/** Handles one dead letter. `ctx.attempt` counts deliveries of the dead letter itself. */
export type DeadLetterHandler = (
	letter: DeadLetter,
	ctx: { attempt: number; signal: AbortSignal }
) => Promise<void> | void;

/** Dead letters of one group of a contract, from `bus.deadLetters(contract, group)`. */
export type DeadLetters = {
	/**
	 * Reads the dead-letter topic. A failing handler is retried with backoff for as long as it
	 * fails: a dead letter has nowhere else to go.
	 */
	consume(handler: DeadLetterHandler, options?: ConsumerOptions): Consumer;
	/**
	 * Sends dead letters back to the group that failed them, as new messages, and removes them from
	 * the dead-letter topic. Other groups of an event do not get them again. Resolves with the number
	 * moved. `onLetter` sees each dead letter as it is moved, to log or count what goes back.
	 *
	 * @example
	 * <!-- snippet: integration/stands/usage/app/retries.ts#retries-requeue-report -->
	 * ```ts
	 * await bus.deadLetters(sendEmail).requeue({
	 * 	onLetter: (letter) => console.log(letter.id, letter.reason, letter.error)
	 * });
	 * ```
	 */
	requeue(options?: { limit?: number; onLetter?: (letter: DeadLetter) => void }): Promise<number>;
	/** Counters of the dead-letter topic: how many letters wait, on drivers that report stats. */
	stats(): Promise<QueueStats>;
};

/** What `createBus` returns: sends messages, runs consumers and closes them all. */
export type Bus = {
	/**
	 * Validates the payload and sends one job to its workers. Resolves once the driver confirmed it.
	 *
	 * @example
	 * <!-- snippet: integration/stands/usage/app/jobs.ts#jobs-enqueue -->
	 * ```ts
	 * const { id } = await bus.enqueue(sendEmail, { to: 'ada@example.com', template: 'welcome' });
	 * ```
	 */
	enqueue<C extends JobContract>(
		job: C,
		payload: PayloadInput<C>,
		options?: SendOptions
	): Promise<{
		/** The message id, `ce-id`: a UUIDv7. */
		id: string;
	}>;
	/**
	 * Validates the payload and sends one event to every group subscribed to it.
	 *
	 * @example
	 * <!-- snippet: integration/stands/usage/app/events.ts#events-publish -->
	 * ```ts
	 * await bus.publish(orderPlaced, { orderId: 'o-42', total: 99.5 }, { subject: 'o-42' });
	 * ```
	 */
	publish<C extends EventContract>(
		event: C,
		payload: PayloadInput<C>,
		options?: SendOptions
	): Promise<{
		/** The message id, `ce-id`: a UUIDv7. */
		id: string;
	}>;
	/**
	 * Validates and builds the message without sending it, for a driver's transactional publish.
	 * Runs publish middleware and ensures the topic (and a job's group) like a send does, so the
	 * message reaches its groups whenever the caller publishes it.
	 */
	prepare<C extends Contract>(
		contract: C,
		payload: PayloadInput<C>,
		options?: SendOptions
	): Promise<OutboundMessage>;
	/**
	 * Runs a worker for a job. A handler that throws is retried with backoff up to `maxAttempts`,
	 * then the job goes to the dead-letter topic.
	 *
	 * @example
	 * <!-- snippet: integration/stands/usage/app/jobs.ts#jobs-worker -->
	 * ```ts
	 * const worker = bus.work(
	 * 	sendEmail,
	 * 	async (payload, ctx) => {
	 * 		await mailer.send(payload, { signal: ctx.signal });
	 * 	},
	 * 	{ concurrency: 10, timeoutMs: 60_000 }
	 * );
	 * ```
	 */
	work<C extends JobContract>(
		job: C,
		handler: Handler<PayloadOutput<C>>,
		options?: ConsumerOptions
	): Consumer;
	/**
	 * Subscribes a group to an event. Every group gets each event once and retries and
	 * dead-letters on its own.
	 *
	 * @example
	 * <!-- snippet: integration/stands/usage/app/events.ts#events-subscribe -->
	 * ```ts
	 * const billing = bus.subscribe(orderPlaced, 'billing', async (event, ctx) => {
	 * 	await invoices.create(event.orderId);
	 * });
	 *
	 * const mail = bus.subscribe(orderPlaced, 'mail', async (event) => {
	 * 	await mailer.orderConfirmation(event.orderId);
	 * });
	 * ```
	 */
	subscribe<C extends EventContract>(
		event: C,
		group: string,
		handler: Handler<PayloadOutput<C>>,
		options?: ConsumerOptions
	): Consumer;
	/** `group` defaults to `JOB_GROUP` for jobs and is required for events. */
	deadLetters(contract: Contract, group?: string): DeadLetters;
	/**
	 * Counters of one group's queue: how many messages wait, and on drivers that can tell, how many
	 * are in flight or delayed. `group` defaults as in `deadLetters`. Throws when the driver does not
	 * report stats (every built-in driver does).
	 */
	stats(contract: Contract, group?: string): Promise<QueueStats>;
	/** Stops every consumer gracefully, then closes the driver. */
	close(): Promise<void>;
};

const encoder = new TextEncoder();
const MAX_ERROR_BYTES = 1024;
/** `requeue` stops when the dead-letter topic yields nothing for this long. */
const REQUEUE_IDLE_MS = 1000;

const decoder = new TextDecoder();

function truncate(text: string, bytes: number): string {
	const encoded = encoder.encode(text);
	if (encoded.byteLength <= bytes) return text;
	// A character cut in half decodes to U+FFFD; drop it, and a space the cut leaves at the end.
	return decoder.decode(encoded.subarray(0, bytes)).replace(/�$/, '').trimEnd();
}

const errorMessage = (error: unknown) => (error instanceof Error ? error.message : String(error));

const optionalInt = (value: string | undefined) =>
	value === undefined || !/^\d+$/.test(value) ? undefined : Number(value);

function optionalDate(value: string | undefined): Date | undefined {
	const date = value === undefined ? undefined : new Date(value);
	return date && !Number.isNaN(date.getTime()) ? date : undefined;
}

function toDeadLetter(delivery: Delivery): DeadLetter {
	const { headers } = delivery;
	return {
		id: delivery.id,
		headers,
		body: delivery.body,
		reason: headers[LIBRARY_HEADERS.deadLetterReason],
		error: headers[LIBRARY_HEADERS.deadLetterError],
		attempts: optionalInt(headers[LIBRARY_HEADERS.deadLetterAttempts]),
		group: headers[LIBRARY_HEADERS.deadLetterGroup],
		at: optionalDate(headers[LIBRARY_HEADERS.deadLetterAt])
	};
}

/**
 * Room a sent message leaves for the `bk-dead-letter-*` headers, so that it still fits the driver's
 * `maxMessageBytes` when it is dead-lettered: the error is cut to 1 KiB, the rest stays far below.
 */
const DEAD_LETTER_HEADROOM = 2048;

// The one place the library logs: an error nobody chose to handle must not vanish.
const logError: ConsumerErrorHandler = (error, { topic, group, phase }) =>
	console.error(`[broker-kit] ${phase} error in ${topic}/${group}, recovering:`, error);

/** How long `close()` waits past `shutdownTimeoutMs` for the last settles and the driver. */
const CLOSE_GRACE_MS = 5_000;

/**
 * Creates the bus: one object to send jobs and events and to run workers and subscribers over
 * the given driver. `close()` stops every consumer gracefully, then closes the driver.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/getting-started/main.ts#getting-started-bus -->
 * ```ts
 * import { createBus } from 'broker-kit';
 * import { memory } from 'broker-kit/memory';
 *
 * import { resizeImage } from './contracts.ts';
 *
 * const bus = createBus({ driver: memory(), source: 'media-service' });
 *
 * // A worker: starts consuming right away.
 * bus.work(resizeImage, async ({ url, width }, ctx) => {
 * 	await resize(url, width, { signal: ctx.signal });
 * });
 *
 * // Anywhere else in the application:
 * await bus.enqueue(resizeImage, { url: 'https://example.com/cat.png', width: 640 });
 *
 * // On shutdown: waits for running handlers, then closes the driver.
 * await bus.close();
 * ```
 */
export function createBus(options: BusOptions): Bus {
	const {
		driver,
		source = 'broker-kit',
		middleware = [],
		shutdownTimeoutMs = 30_000,
		onError = logError
	} = options;
	assertText('source', source);
	if (!(
		Number.isFinite(shutdownTimeoutMs) &&
		shutdownTimeoutMs >= 0 &&
		shutdownTimeoutMs <= MAX_TIMER_MS
	)) {
		throw new RangeError(
			`shutdownTimeoutMs must be a number of ms from 0 to ${MAX_TIMER_MS}, got ${shutdownTimeoutMs}`
		);
	}
	const { capabilities } = driver;
	const publishSteps = middleware.flatMap((m) => (m.publish ? [m.publish.bind(m)] : []));
	const consumeSteps = middleware.flatMap((m) => (m.consume ? [m.consume.bind(m)] : []));
	const ensured = new Map<string, Promise<void>>();
	const consumers = new Set<Consumer>();
	let closing: Promise<void> | undefined;

	const assertOpen = () => {
		if (closing) throw new Error('The bus is closed');
	};

	/**
	 * `driver.ensure`, once per topic and group list; a failure is retried on the next call. `fresh`
	 * runs it again even when it succeeded before: a consumer reconnecting after an error may face a
	 * broker that lost its topology (a restart without persistence, a failover to an empty replica).
	 */
	const ensure = (topic: string, groups: string[], fresh = false) => {
		const key = [topic, ...groups].join('\n');
		let ensuring = ensured.get(key);
		if (!ensuring || fresh) {
			ensuring = driver.ensure({ topics: [{ name: topic, groups }] });
			ensured.set(key, ensuring);
			const own = ensuring;
			// A fresh run may have replaced this one meanwhile: only this one's failure is forgotten.
			own.catch(() => ensured.get(key) === own && ensured.delete(key));
		}
		return ensuring;
	};

	/** A consumer's `ready`: the first call shares the cached ensure, every reconnect runs it again. */
	const readyOf = (topic: string, group: string) => {
		let again = false;
		return () => {
			const ensuring = ensure(topic, [group], again);
			again = true;
			return ensuring;
		};
	};

	const producerGroups = (contract: Contract) => (contract.kind === 'job' ? [JOB_GROUP] : []);

	function groupOf(contract: Contract, group: string | undefined): string {
		if (group === undefined) {
			if (contract.kind === 'job') return JOB_GROUP;
			throw new TypeError(`Event "${contract.type}": pass the subscriber group`);
		}
		assertName('group', group);
		if (group === DEAD_LETTER_GROUP) {
			throw new TypeError(`"${DEAD_LETTER_GROUP}" is reserved for dead-letter topics`);
		}
		return group;
	}

	function notBeforeOf(options: SendOptions, now: number): number | undefined {
		const { delayMs, at } = options;
		if (delayMs !== undefined && at !== undefined) {
			throw new TypeError('Pass either delayMs or at, not both');
		}
		if (delayMs !== undefined && !(Number.isFinite(delayMs) && delayMs >= 0)) {
			throw new RangeError(`delayMs must be a finite number >= 0, got ${delayMs}`);
		}
		const notBefore =
			delayMs !== undefined ? now + delayMs : at instanceof Date ? at.getTime() : at;
		if (notBefore === undefined) return undefined;
		if (!Number.isFinite(notBefore)) throw new RangeError(`Invalid delivery time: ${String(at)}`);
		if (notBefore - now > capabilities.maxDelayMs) {
			throw new RangeError(
				`A delay of ${notBefore - now} ms is longer than the ${driver.name} driver supports (maxDelayMs ${capabilities.maxDelayMs})`
			);
		}
		return notBefore;
	}

	async function produce(
		contract: Contract,
		payload: unknown,
		options: SendOptions,
		operation: ProducerOperation
	): Promise<{ id: string; message: OutboundMessage | undefined }> {
		assertOpen();
		const { dedupKey, subject } = options;
		const { topic } = contract;
		if (subject !== undefined) assertText('subject', subject);
		if (dedupKey !== undefined) assertText('dedupKey', dedupKey);
		if (dedupKey !== undefined && capabilities.dedup === null) {
			throw new Error(
				`The ${driver.name} driver does not deduplicate messages: dedupKey is not supported`
			);
		}
		const now = Date.now();
		const notBefore = notBeforeOf(options, now);
		const value = await validate(topic, contract.schema, payload);
		const body = encodeBody(value);
		const id = uuidv7(now);
		const headers = envelopeHeaders({ id, source, type: topic, time: new Date(now), subject });
		const span = startProducerSpan(
			operation,
			{
				[ATTR.system]: driver.name,
				[ATTR.operationType]: operation,
				[ATTR.operationName]: operation,
				[ATTR.destination]: topic,
				[ATTR.messageId]: id,
				[ATTR.bodySize]: body.byteLength
			},
			context.active()
		);
		span.inject(headers);
		const ctx: PublishContext = { contract, payload: value, headers };
		let message: OutboundMessage | undefined;
		try {
			await context.with(span.context, () =>
				compose(publishSteps, ctx, async () => {
					// Middleware may have added headers: they must survive every driver unchanged.
					assertHeaders(ctx.headers);
					const size = messageSize(ctx.headers, body);
					const limit = capabilities.maxMessageBytes - DEAD_LETTER_HEADROOM;
					if (size > limit) {
						throw new RangeError(
							`The message is ${size} bytes (body and headers), over ${limit}: the ${driver.name} driver accepts ${capabilities.maxMessageBytes}, less 2 KiB kept for dead-letter headers`
						);
					}
					message = {
						id,
						topic,
						headers: ctx.headers,
						body,
						...(notBefore !== undefined && { notBefore }),
						...(dedupKey !== undefined && { dedupKey })
					};
					// prepare ensures too: the caller publishes the message later, in its own transaction.
					await ensure(topic, producerGroups(contract));
					if (operation === 'send') {
						try {
							await driver.publish([message]);
						} catch (error) {
							// The topic may be gone with the broker's data: the next send declares it again.
							for (const key of ensured.keys()) {
								if (key.split('\n')[0] === topic) ensured.delete(key);
							}
							throw error;
						}
					}
				})
			);
		} catch (error) {
			span.end(error);
			throw error;
		}
		span.end(undefined, message !== undefined);
		return { id, message };
	}

	const send = async (contract: Contract, payload: unknown, options: SendOptions = {}) => {
		// A middleware that skips next() skips the send; the id is returned all the same.
		const { id } = await produce(contract, payload, options, 'send');
		return { id };
	};

	function track(consumer: Consumer): Consumer {
		consumers.add(consumer);
		// Also a consumer that stopped itself, when its onError threw.
		const forget = () => void consumers.delete(consumer);
		consumer.done.then(forget, forget);
		return consumer;
	}

	function consumeMessages(
		contract: Contract,
		group: string,
		handler: Handler<unknown>,
		consumerOptions: ConsumerOptions
	): Consumer {
		assertOpen();
		const o = resolveConsumerOptions(consumerOptions, capabilities, driver.name);
		const { topic } = contract;
		return track(
			startConsumer({
				driver,
				subscription: {
					topic,
					group,
					maxInFlight: o.concurrency,
					leaseMs: o.leaseMs,
					deadLetterTopic: deadLetterTopic(topic, group)
				},
				ready: readyOf(topic, group),
				shutdownTimeoutMs,
				onError,
				extendEveryMs: o.extendEveryMs,
				process: (delivery, shutdown) =>
					processMessage(contract, group, handler, o, delivery, shutdown)
			})
		);
	}

	async function processMessage(
		contract: Contract,
		group: string,
		handler: Handler<unknown>,
		o: ResolvedConsumerOptions,
		delivery: Delivery,
		shutdown: AbortSignal
	): Promise<void> {
		const { attempt } = delivery;
		const span = startConsumerSpan(
			consumerAttributes(contract.topic, group, delivery),
			delivery.headers
		);
		let failed = false;
		let error: unknown;
		let reason: DeadLetterReason | undefined;
		const failWith = (cause: unknown, deadLetterReason: DeadLetterReason | undefined) => {
			failed = true;
			error = cause;
			reason = deadLetterReason;
		};

		if (!Number.isFinite(attempt)) {
			failWith(new Error('The driver gave no valid attempt number'), 'invalid-message');
		} else if (attempt > o.maxAttempts) {
			// A message that crashed the process on every delivery never reaches the handler again.
			failWith(
				new Error(
					`Delivery attempt ${attempt} is over maxAttempts (${o.maxAttempts}); the handler was not run`
				),
				'max-attempts'
			);
		} else {
			// Set only by a decode or validation that finished in time; a late one changes nothing.
			let invalid: { cause: unknown } | undefined;
			// timeoutMs bounds everything a delivery waits for: an async schema and consume middleware
			// as well as the handler. A step that hangs is left behind, and its slot freed.
			const handle = async (signal: AbortSignal) => {
				let message: DecodedMessage;
				let payload: unknown;
				try {
					message = decode(delivery.headers, delivery.body);
					payload = await validate(contract.topic, contract.schema, message.data);
				} catch (cause) {
					if (!signal.aborted) invalid = { cause };
					return;
				}
				// The delivery is settled already: no middleware starts for it.
				if (signal.aborted) return;
				const { data: _, headers, ...event } = message;
				const ctx: ConsumeContext = {
					contract,
					message: { ...event, headers, payload },
					attempt,
					group
				};
				await context.with(span.context, () =>
					compose(consumeSteps, ctx, () =>
						// Ends at the abort even if the handler goes on, so that `next()` rejects and middleware
						// can clean up. Already aborted: the handler does not start.
						untilAborted(
							() =>
								handler(payload, {
									id: delivery.id,
									attempt,
									maxAttempts: o.maxAttempts,
									headers,
									event,
									signal
								}),
							signal
						)
					)
				);
			};
			try {
				await runWithTimeout(handle, shutdown, o.timeoutMs);
				if (invalid) failWith(invalid.cause, 'invalid-message');
			} catch (cause) {
				failWith(
					cause,
					shutdown.aborted
						? undefined
						: cause instanceof NonRetryableError
							? 'non-retryable'
							: attempt >= o.maxAttempts
								? 'max-attempts'
								: undefined
				);
			}
		}

		try {
			if (!failed) await delivery.ack();
			else if (reason) {
				await delivery.deadLetter({
					[LIBRARY_HEADERS.deadLetterReason]: reason,
					[LIBRARY_HEADERS.deadLetterError]: truncate(
						oneLine(errorMessage(error)),
						MAX_ERROR_BYTES
					),
					[LIBRARY_HEADERS.deadLetterAttempts]: String(attempt),
					[LIBRARY_HEADERS.deadLetterGroup]: group,
					[LIBRARY_HEADERS.deadLetterAt]: new Date().toISOString()
				});
			} else if (shutdown.aborted) await delivery.release();
			else await delivery.retry(o.backoff(attempt));
		} finally {
			span.end(failed ? (error ?? new Error('undefined was thrown')) : undefined);
		}
	}

	const consumerAttributes = (topic: string, group: string, delivery: Delivery): Attributes => ({
		[ATTR.system]: driver.name,
		[ATTR.operationType]: 'process',
		[ATTR.operationName]: 'process',
		[ATTR.destination]: topic,
		[ATTR.consumerGroup]: group,
		[ATTR.messageId]: delivery.id,
		[ATTR.bodySize]: delivery.body.byteLength
	});

	function deadLetters(contract: Contract, groupOption?: string): DeadLetters {
		const group = groupOf(contract, groupOption);
		const topic = deadLetterTopic(contract.topic, group);

		return {
			consume(handler, consumerOptions = {}) {
				assertOpen();
				const { maxAttempts = 5 } = consumerOptions;
				if (!(Number.isInteger(maxAttempts) && maxAttempts >= 1)) {
					throw new RangeError(`maxAttempts must be an integer >= 1, got ${maxAttempts}`);
				}
				// The backoff grows up to maxAttempts − 1 and then stays there.
				const o = resolveConsumerOptions(
					{ ...consumerOptions, maxAttempts: Math.max(maxAttempts, 2) },
					capabilities,
					driver.name
				);
				const backoffCap = o.maxAttempts - 1;
				return track(
					startConsumer({
						driver,
						subscription: {
							topic,
							group: DEAD_LETTER_GROUP,
							maxInFlight: o.concurrency,
							leaseMs: o.leaseMs,
							deadLetterTopic: topic
						},
						ready: readyOf(contract.topic, group),
						shutdownTimeoutMs,
						onError,
						extendEveryMs: o.extendEveryMs,
						async process(delivery, shutdown) {
							const span = startConsumerSpan(
								consumerAttributes(topic, DEAD_LETTER_GROUP, delivery),
								delivery.headers
							);
							let failed = false;
							let error: unknown;
							try {
								const letter = toDeadLetter(delivery);
								await context.with(span.context, () =>
									runWithTimeout(
										(signal) => handler(letter, { attempt: delivery.attempt, signal }),
										shutdown,
										o.timeoutMs
									)
								);
							} catch (cause) {
								failed = true;
								error = cause;
							}
							try {
								if (!failed) await delivery.ack();
								else if (shutdown.aborted) await delivery.release();
								else
									await delivery.retry(
										o.backoff(Math.min(delivery.attempt || backoffCap, backoffCap))
									);
							} finally {
								span.end(failed ? (error ?? new Error('undefined was thrown')) : undefined);
							}
						}
					})
				);
			},

			async stats() {
				if (!driver.stats) {
					throw new Error(`The ${driver.name} driver does not report queue stats`);
				}
				if (contract.kind === 'job') await ensure(contract.topic, [group]);
				return driver.stats(topic, DEAD_LETTER_GROUP);
			},

			async requeue(requeueOptions = {}) {
				assertOpen();
				const { limit = Infinity, onLetter } = requeueOptions;
				if (!(limit === Infinity || (Number.isSafeInteger(limit) && limit >= 0))) {
					throw new RangeError(`limit must be an integer >= 0, got ${limit}`);
				}
				if (limit === 0) return 0;
				await ensure(contract.topic, [group]);
				let target = limit;
				if (driver.stats) {
					// Every letter in the topic, also one a failed dead-letter handler is retrying: NATS counts
					// a message delivered once as in flight, Redis a pending retry as delayed. The bound keeps
					// a letter that fails again during the run from being moved twice.
					const {
						waiting,
						inFlight = 0,
						delayed = 0
					} = await driver.stats(topic, DEAD_LETTER_GROUP);
					target = Math.min(target, waiting + inFlight + delayed);
				}
				const controller = new AbortController();
				const iterator = driver
					.consume(
						{
							topic,
							group: DEAD_LETTER_GROUP,
							maxInFlight: 1,
							leaseMs: Math.min(60_000, capabilities.lease.maxMs),
							// A dead-letter reader may hold a letter for longer than that.
							keepGroupLease: true,
							deadLetterTopic: topic
						},
						controller.signal
					)
					[Symbol.asyncIterator]();
				let moved = 0;
				try {
					while (moved < target) {
						const pending = iterator.next();
						let wake = () => {};
						const idle = new Promise<undefined>((resolve) => (wake = () => resolve(undefined)));
						const timer = setTimeout(wake, REQUEUE_IDLE_MS);
						const next = await Promise.race([pending, idle]);
						clearTimeout(timer);
						if (!next) {
							// Abandoned: whatever it still delivers is released by the abort below.
							pending.catch(() => {});
							break;
						}
						if (next.done) break;
						const delivery = { ...next.value, headers: safeHeaders(next.value.headers) };
						const headers = Object.fromEntries(
							Object.entries(delivery.headers).filter(
								([name]) => !name.startsWith(`${HEADER_PREFIX}dead-letter-`)
							)
						);
						const id = uuidv7();
						headers['ce-id'] = id;
						// Another client's ce-id may hold a line break, which NATS refuses in a plain header.
						headers[LIBRARY_HEADERS.requeuedFrom] = oneLine(
							delivery.headers['ce-id'] ?? delivery.id
						);
						// Back to the one group that failed it: the other groups already handled it.
						await driver.publish([
							{ id, topic: contract.topic, group, headers, body: delivery.body }
						]);
						await delivery.ack();
						moved++;
						onLetter?.(toDeadLetter(delivery));
					}
				} finally {
					// Abort first: it releases a delivery taken after the loop stopped.
					controller.abort();
					await iterator.return?.();
				}
				return moved;
			}
		};
	}

	return {
		enqueue: (job, payload, sendOptions) => send(job, payload, sendOptions),
		publish: (event, payload, sendOptions) => send(event, payload, sendOptions),

		async prepare(contract, payload, sendOptions = {}) {
			const { message } = await produce(contract, payload, sendOptions, 'create');
			if (!message) throw new Error('A publish middleware did not call next(): nothing to prepare');
			return message;
		},

		work: (job, handler, consumerOptions = {}) =>
			consumeMessages(job, JOB_GROUP, handler as Handler<unknown>, consumerOptions),

		subscribe(event, group, handler, consumerOptions = {}) {
			assertName('group', group);
			if (group === DEAD_LETTER_GROUP) {
				throw new TypeError(`"${DEAD_LETTER_GROUP}" is reserved for dead-letter topics`);
			}
			return consumeMessages(event, group, handler as Handler<unknown>, consumerOptions);
		},

		deadLetters,

		async stats(contract, group) {
			if (!driver.stats) {
				throw new Error(`The ${driver.name} driver does not report queue stats`);
			}
			const target = groupOf(contract, group);
			// A job's group is declared like enqueue does, so counting before the first send works. An
			// event's group is not: declaring it here would start keeping messages nobody reads.
			if (contract.kind === 'job') await ensure(contract.topic, [target]);
			return driver.stats(contract.topic, target);
		},

		close: () =>
			(closing ??= (async () => {
				let closingDriver: Promise<void> | undefined;
				const closeDriver = () => (closingDriver ??= driver.close());
				const graceful = (async () => {
					await Promise.all([...consumers].map((consumer) => consumer.close()));
					await closeDriver();
				})();
				// On a connection gone silent, settles and the driver's close can wait out several socket
				// timeouts. Past the deadline close() returns all the same: deliveries still unsettled come
				// back after their lease, as after a crash, and the process can exit before it is killed.
				let timer: ReturnType<typeof setTimeout> | undefined;
				const deadline = new Promise<void>((resolve) => {
					timer = setTimeout(resolve, Math.min(shutdownTimeoutMs + CLOSE_GRACE_MS, MAX_TIMER_MS));
				});
				graceful.catch(() => {});
				try {
					await Promise.race([graceful, deadline]);
				} finally {
					clearTimeout(timer);
				}
				// Past the deadline the driver is closed all the same: its connections are what a stuck
				// consumer waits on, and left open they would keep the process alive.
				closeDriver().catch(() => {});
			})())
	};
}
