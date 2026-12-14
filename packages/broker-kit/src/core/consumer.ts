/**
 * The consumer loop shared by workers, subscribers and dead-letter readers: pulls deliveries,
 * runs one task per delivery, extends leases, reconnects after driver errors, and shuts down
 * gracefully.
 */
import type { Capabilities, Delivery, Driver, Subscription } from '../driver.ts';
import type { Backoff } from './backoff.ts';

import { safeHeaders } from '../message.ts';
import { HandlerTimeoutError } from './errors.ts';
import { resolveBackoff } from './backoff.ts';

/** Options of `work`, `subscribe` and `deadLetters(...).consume`. */
export type ConsumerOptions = {
	/** Deliveries handled at the same time. Default 1. */
	concurrency?: number;
	/** Deliveries per message, the first one included, before it is dead-lettered. Default 5. */
	maxAttempts?: number;
	/** Delay before a retry. Default: exponential, 1 s base, factor 2, 5 min cap, full jitter. */
	backoff?: Backoff;
	/**
	 * Time for one delivery, ms: an async schema, consume middleware and the handler together.
	 * Running out aborts `ctx.signal` and counts as a failure. Default 30 000.
	 */
	timeoutMs?: number;
	/**
	 * How long the broker waits for a settle before redelivering, ms. Default `timeoutMs + 30 000`,
	 * at most the driver's `lease.maxMs`.
	 * Extended automatically while the handler runs when the driver supports it.
	 */
	leaseMs?: number;
};

export type ResolvedConsumerOptions = {
	concurrency: number;
	maxAttempts: number;
	backoff: (attempt: number) => number;
	timeoutMs: number;
	leaseMs: number;
	/** Interval of lease extension, or undefined when the driver cannot extend. */
	extendEveryMs: number | undefined;
};

/** A running worker, subscriber or dead-letter reader. */
export type Consumer = {
	/**
	 * Resolves once the topology is ensured and the consumer is reading: messages sent after this
	 * reach it. Rejects when the consumer is closed before it started.
	 */
	readonly ready: Promise<void>;
	/** Stops taking deliveries, waits for running handlers (up to the bus shutdown timeout). */
	close(): Promise<void>;
	/**
	 * Resolves once the consumer is closed. Driver errors do not end it: they are reported through
	 * the bus `onError` and the consumer reconnects. Rejects only when `onError` itself throws,
	 * which stops the consumer. Never an unhandled rejection when nobody awaits it.
	 */
	readonly done: Promise<void>;
};

/** Where a consumer error happened. */
export type ConsumerErrorContext = {
	/** Topic of the consumer. */
	topic: string;
	/** Group of the consumer. */
	group: string;
	/**
	 * `start`: ensuring the topology; `consume`: the driver's delivery stream failed or ended;
	 * `settle`: ack, retry, deadLetter or release threw; `process`: the core failed to handle a
	 * delivery (for example a backoff function returned an invalid delay).
	 */
	phase: 'start' | 'consume' | 'settle' | 'process';
};

/** The bus `onError` option: sees errors a consumer recovers from. Throwing stops that consumer. */
export type ConsumerErrorHandler = (error: unknown, context: ConsumerErrorContext) => void;

/** The longest delay `setTimeout` takes; above it, timers fire at once. */
export const MAX_TIMER_MS = 2 ** 31 - 1;

/**
 * Reconnect delay after a driver error: doubles from the first value up to the second. The ceiling
 * leaves room in the 30 s a worker has to recover (docs/reference/failure-guarantees.md): PgBouncer
 * alone may refuse logins for more than 20 s after the database is back.
 */
const RECONNECT_MS = [100, 5000] as const;

function assertCount(name: string, value: number): void {
	if (!Number.isInteger(value) || value < 1) {
		throw new RangeError(`${name} must be an integer >= 1, got ${value}`);
	}
}

function assertDuration(name: string, value: number): void {
	if (!Number.isFinite(value) || value <= 0 || value > MAX_TIMER_MS) {
		throw new RangeError(
			`${name} must be a number of ms above 0 and up to ${MAX_TIMER_MS}, got ${value}`
		);
	}
}

/** Applies defaults and checks the options against the driver, so a mismatch fails at startup. */
export function resolveConsumerOptions(
	options: ConsumerOptions,
	capabilities: Capabilities,
	driverName: string
): ResolvedConsumerOptions {
	const { concurrency = 1, maxAttempts = 5, backoff = {}, timeoutMs = 30_000 } = options;
	const { lease } = capabilities;
	const { leaseMs = Math.min(timeoutMs + 30_000, lease.maxMs) } = options;
	assertCount('concurrency', concurrency);
	assertCount('maxAttempts', maxAttempts);
	assertDuration('timeoutMs', timeoutMs);
	assertDuration('leaseMs', leaseMs);
	if (leaseMs > lease.maxMs) {
		throw new RangeError(
			`leaseMs ${leaseMs} is longer than the ${driverName} driver allows (lease.maxMs ${lease.maxMs})`
		);
	}
	if (!lease.extend && lease.kind === 'timer' && leaseMs <= timeoutMs) {
		throw new RangeError(
			`leaseMs (${leaseMs}) must be longer than timeoutMs (${timeoutMs}): the ${driverName} driver cannot extend leases, so a running handler would lose its message to another consumer`
		);
	}
	// A connection lease runs out at lease.maxMs whatever leaseMs says (RabbitMQ's consumer timeout).
	if (!lease.extend && lease.kind === 'connection' && lease.maxMs <= timeoutMs) {
		throw new RangeError(
			`timeoutMs (${timeoutMs}) must be shorter than the ${driverName} driver's lease.maxMs (${lease.maxMs}): it cannot extend leases, so a handler still running then would lose its message to another consumer`
		);
	}
	return {
		concurrency,
		maxAttempts,
		backoff: resolveBackoff(backoff, maxAttempts, capabilities.maxDelayMs),
		timeoutMs,
		leaseMs,
		extendEveryMs: lease.kind === 'timer' && lease.extend ? leaseMs / 2 : undefined
	};
}

/**
 * Runs `fn` with a signal that aborts on `shutdown` or after `timeoutMs`. Rejects with the abort
 * reason as soon as the signal aborts, even if `fn` keeps running.
 */
export async function runWithTimeout(
	fn: (signal: AbortSignal) => Promise<void> | void,
	shutdown: AbortSignal,
	timeoutMs: number
): Promise<void> {
	// Shutdown began before the delivery was handled: nothing starts.
	if (shutdown.aborted) throw shutdown.reason;
	const timeout = new AbortController();
	const signal = AbortSignal.any([shutdown, timeout.signal]);
	const timer = setTimeout(
		() => timeout.abort(new HandlerTimeoutError(`Handling timed out after ${timeoutMs} ms`)),
		timeoutMs
	);
	try {
		await untilAborted(fn, signal);
	} finally {
		clearTimeout(timer);
	}
}

/** Runs `fn`; rejects with the abort reason as soon as `signal` aborts, even if `fn` keeps running. */
export async function untilAborted(
	fn: (signal: AbortSignal) => Promise<void> | void,
	signal: AbortSignal
): Promise<void> {
	if (signal.aborted) throw signal.reason;
	let onAbort = () => {};
	const aborted = new Promise<never>((_, reject) => {
		onAbort = () => reject(signal.reason);
		signal.addEventListener('abort', onAbort, { once: true });
	});
	const running = Promise.resolve().then(() => fn(signal));
	// It may settle after the race is lost; that outcome is already decided.
	running.catch(() => {});
	try {
		await Promise.race([running, aborted]);
	} finally {
		signal.removeEventListener('abort', onAbort);
	}
}

const waitAtMost = (promise: Promise<unknown>, ms: number) =>
	new Promise<void>((resolve) => {
		const timer = setTimeout(resolve, ms);
		void promise.then(() => {
			clearTimeout(timer);
			resolve();
		});
	});

/** Waits `ms`, or less when `signal` aborts; not at all when it already has. */
const pause = (ms: number, signal: AbortSignal) =>
	new Promise<void>((resolve) => {
		// An onError handler may close the consumer before the pause starts.
		if (signal.aborted) return resolve();
		const done = () => {
			clearTimeout(timer);
			signal.removeEventListener('abort', done);
			resolve();
		};
		const timer = setTimeout(done, ms);
		signal.addEventListener('abort', done, { once: true });
	});

export type ConsumerLoop = {
	driver: Driver;
	subscription: Subscription;
	/** Called before every `consume`: `ensure` the topology. */
	ready: () => Promise<void>;
	shutdownTimeoutMs: number;
	extendEveryMs: number | undefined;
	onError: ConsumerErrorHandler;
	/**
	 * Handles and settles one delivery. `shutdown` aborts when the shutdown timeout ran out: the
	 * task should release the delivery. Settle calls never throw here (see `guard`).
	 */
	process: (delivery: Delivery, shutdown: AbortSignal) => Promise<void>;
};

/** One `driver.consume` call. Its signal is aborted once it ended and none of its deliveries is open. */
type Session = { controller: AbortController; open: number; ended: boolean };

export function startConsumer(loop: ConsumerLoop): Consumer {
	const { driver, subscription, shutdownTimeoutMs, extendEveryMs } = loop;
	const { topic, group, maxInFlight } = subscription;
	const sessions = new Set<Session>();
	const running = new Map<Promise<void>, AbortController>();
	/** Aborted when closing starts: ends reconnect pauses. */
	const closingSignal = new AbortController();
	let stopping = false;
	let fatal: { error: unknown } | undefined;
	let wake = () => {};
	const changed = () => new Promise<void>((resolve) => (wake = resolve));
	let sessionsAborted = () => {};
	const allSessionsAborted = new Promise<void>((resolve) => (sessionsAborted = resolve));

	const report = (error: unknown, phase: ConsumerErrorContext['phase']) => {
		try {
			loop.onError(error, { topic, group, phase });
		} catch (handlerError) {
			fatal ??= { error: handlerError };
			void close();
		}
	};

	const endSession = (session: Session) => {
		session.ended = true;
		// Aborting earlier would release deliveries that running handlers still hold.
		if (session.open === 0) {
			session.controller.abort();
			sessions.delete(session);
		}
	};

	/**
	 * A failed settle call is reported, not thrown. The delivery is then handed back with
	 * `release`: left unsettled it would hold one of the driver's `maxInFlight` slots until its
	 * session ends. If `release` fails too (the connection is gone), the message comes back the way
	 * a crashed consumer's would: when its lease expires or its connection closes.
	 */
	const guard = (delivery: Delivery): Delivery => {
		const release = async () => {
			try {
				await delivery.release();
			} catch (error) {
				report(error, 'settle');
			}
		};
		const settle =
			<A extends unknown[]>(call: (...args: A) => Promise<void>) =>
			async (...args: A) => {
				try {
					await call(...args);
				} catch (error) {
					report(error, 'settle');
					await release();
				}
			};
		return {
			...delivery,
			// What a broker holds may have been written by anyone: no handler gets broken headers or a
			// broken count, and a broken count dead-letters the message instead of looping.
			headers: safeHeaders(delivery.headers),
			attempt:
				Number.isSafeInteger(delivery.attempt) && delivery.attempt >= 1 ? delivery.attempt : NaN,
			ack: settle(() => delivery.ack()),
			retry: settle((delayMs: number) => delivery.retry(delayMs)),
			deadLetter: settle((headers: Record<string, string>) => delivery.deadLetter(headers)),
			release
		};
	};

	const run = (delivery: Delivery, session: Session) => {
		session.open++;
		const shutdown = new AbortController();
		const guarded = guard(delivery);
		const extend = delivery.extend?.bind(delivery);
		// One extend at a time: on a slow broker they would otherwise pile up behind each other.
		let extending: Promise<void> | undefined;
		const timer =
			extendEveryMs !== undefined && extend
				? setInterval(() => {
						extending ??= extend()
							.catch(() => {})
							.finally(() => (extending = undefined));
					}, extendEveryMs)
				: undefined;
		const task: Promise<void> = loop
			.process(guarded, shutdown.signal)
			.catch((error: unknown) => {
				report(error, 'process');
				return guarded.release();
			})
			.finally(() => {
				clearInterval(timer);
				running.delete(task);
				session.open--;
				if (session.ended) endSession(session);
				wake();
			});
		running.set(task, shutdown);
	};

	let started = () => {};
	const ready = new Promise<void>((resolve) => (started = resolve));

	const consumeOnce = async (session: Session) => {
		const iterator = driver
			.consume(subscription, session.controller.signal)
			[Symbol.asyncIterator]();
		try {
			for (;;) {
				// Our own slot count: deliveries of an ended session may still be running.
				while (running.size >= maxInFlight && !stopping) await changed();
				if (stopping) return;
				const next = await iterator.next();
				if (next.done) {
					if (stopping) return;
					throw new Error(
						`The ${driver.name} driver ended the delivery stream of ${topic}/${group}`
					);
				}
				if (stopping) {
					// Taken while shutting down: its handler never starts.
					await guard(next.value).release();
					return;
				}
				deliveries++;
				run(next.value, session);
			}
		} finally {
			if (stopping) {
				// Abort before return(): the driver releases unsettled deliveries on abort only.
				await allSessionsAborted;
				await iterator.return?.().catch(() => {});
			}
		}
	};

	let deliveries = 0;
	const pump = async () => {
		let delayMs: number = RECONNECT_MS[0];
		while (!stopping) {
			let session: Session | undefined;
			const seen = deliveries;
			try {
				await loop.ready();
				if (stopping) break;
				session = { controller: new AbortController(), open: 0, ended: false };
				sessions.add(session);
				started();
				await consumeOnce(session);
			} catch (error) {
				if (stopping) break;
				// A delivery since the last failure means the connection worked: start over.
				if (deliveries !== seen) delayMs = RECONNECT_MS[0];
				report(error, session ? 'consume' : 'start');
				await pause(delayMs, closingSignal.signal);
				delayMs = Math.min(delayMs * 2, RECONNECT_MS[1]);
			} finally {
				if (session) endSession(session);
			}
		}
	};

	const pumping = pump();
	const done = pumping.then(() => {
		if (fatal) throw fatal.error;
	});
	done.catch(() => {});

	let closing: Promise<void> | undefined;
	const stop = async () => {
		stopping = true;
		closingSignal.abort();
		wake();
		await waitAtMost(Promise.allSettled(running.keys()), shutdownTimeoutMs);
		const reason = new Error('The consumer is shutting down');
		for (const controller of running.values()) controller.abort(reason);
		for (const session of sessions) session.controller.abort();
		sessionsAborted();
		await pumping;
	};
	const close = () => (closing ??= stop());

	const readyOrClosed = Promise.race([
		ready,
		pumping.then(() => {
			throw new Error(`The consumer of ${topic}/${group} was closed before it started`);
		})
	]);
	readyOrClosed.catch(() => {});

	return { ready: readyOrClosed, close, done };
}
