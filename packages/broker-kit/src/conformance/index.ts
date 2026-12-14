/**
 * Driver conformance suite. Every rule of the driver contract (`driver.ts`) is a scenario here.
 * Framework-agnostic: each scenario is a plain async function that throws on failure, so it runs
 * under bun:test, vitest, node:test or a hand-written loop.
 *
 * @module broker-kit/conformance
 */
import type { Delivery, Driver, Headers, OutboundMessage, Subscription } from '../driver.ts';

import { assertName, DEAD_LETTER_GROUP, deadLetterTopic } from '../driver.ts';

/** Options of `conformanceScenarios`. */
export type ConformanceOptions = {
	/**
	 * Creates a new driver instance, called several times per scenario. Every instance must reach the
	 * same broker state: a new client to the same server, or one shared in-process server (the
	 * memory driver needs one `createMemoryServer()` for all of them). Close the clients yourself
	 * when the run ends: `driver.close()` leaves them open.
	 */
	createDriver: () => Promise<Driver> | Driver;
	/** Lease used by scenarios, ms. Default 1000. */
	leaseMs?: number;
	/** Upper bound for "the message must arrive" waits, ms. Default 5000. */
	timeoutMs?: number;
};

/** One rule of the driver contract as a test. */
export type Scenario = {
	/** What the scenario checks, for the test title. */
	name: string;
	/** Runs the scenario; throws on failure. */
	run: () => Promise<void>;
	/** Set when the driver's capabilities make the scenario not apply: the reason to skip it. */
	skip?: string;
};

/** A scheduled delivery may show up this much before its time: timer granularity, clock reads. */
const EARLY_MS = 50;
/** Number of messages in batch and competing-consumer scenarios. */
const MANY = 40;

const TIMEOUT = Symbol('timeout');

function fail(message: string): never {
	throw new Error(message);
}

function assert(condition: unknown, message: string): asserts condition {
	if (!condition) fail(message);
}

function assertEqual<T>(actual: T, expected: T, what: string): void {
	if (!Object.is(actual, expected)) {
		fail(`${what}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
	}
}

const showHeaders = (headers: Headers) =>
	JSON.stringify(Object.fromEntries(Object.entries(headers).sort(([a], [b]) => (a < b ? -1 : 1))));

function assertHeaders(actual: Headers, expected: Headers, what: string): void {
	const [a, e] = [showHeaders(actual), showHeaders(expected)];
	if (a !== e) fail(`${what}: expected headers ${e}, got ${a}`);
}

function assertBytes(actual: Uint8Array, expected: Uint8Array, what: string): void {
	assert(actual instanceof Uint8Array, `${what}: body is not a Uint8Array`);
	assertEqual(actual.byteLength, expected.byteLength, `${what}: body length`);
	for (let i = 0; i < expected.byteLength; i++) {
		if (actual[i] !== expected[i]) {
			fail(`${what}: body differs at byte ${i}: expected ${expected[i]}, got ${actual[i]}`);
		}
	}
}

function sameIds(actual: Delivery[], expected: OutboundMessage[], what: string): void {
	const a = actual.map((d) => d.id).sort();
	const e = expected.map((m) => m.id).sort();
	assertEqual(a.join(','), e.join(','), `${what}: delivered ids`);
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function within<T>(promise: Promise<T>, ms: number): Promise<T | typeof TIMEOUT> {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const timeout = new Promise<typeof TIMEOUT>((resolve) => {
		timer = setTimeout(() => resolve(TIMEOUT), Math.max(ms, 0));
	});
	try {
		return await Promise.race([promise, timeout]);
	} finally {
		clearTimeout(timer);
	}
}

/** Retries `check` until it stops throwing or `ms` runs out; rethrows the last failure. */
async function eventually(check: () => Promise<void>, ms: number): Promise<void> {
	const deadline = Date.now() + ms;
	for (;;) {
		try {
			return await check();
		} catch (error) {
			if (Date.now() > deadline) throw error;
		}
		await sleep(50);
	}
}

async function noThrow(what: string, action: () => Promise<void>): Promise<void> {
	try {
		await action();
	} catch (error) {
		fail(`${what} must not throw, it threw: ${error instanceof Error ? error.message : error}`);
	}
}

const uid = () => crypto.randomUUID().replaceAll('-', '').slice(0, 12);
const topicName = () => `conformance.${uid()}`;
const groupName = () => `g-${uid()}`;
const encoder = new TextEncoder();

function message(
	topic: string,
	extra: { headers?: Headers; body?: Uint8Array; notBefore?: number; dedupKey?: string } = {}
): OutboundMessage {
	const id = crypto.randomUUID();
	return {
		id,
		topic,
		body: encoder.encode(`message ${id}`),
		...extra,
		headers: { 'ce-id': id, ...extra.headers }
	};
}

const ensure = (driver: Driver, topic: string, ...groups: string[]) =>
	driver.ensure({ topics: [{ name: topic, groups }] });

/** One `consume` call, read one delivery at a time with timeouts. */
type Reader = {
	/** The next delivery, or undefined when none arrives within `ms`. */
	next(ms: number): Promise<Delivery | undefined>;
	/** The next delivery; fails when none arrives within `ms`. */
	take(ms?: number): Promise<Delivery>;
	/** `n` deliveries within `ms` overall. */
	collect(n: number, ms?: number): Promise<Delivery[]>;
	/** Fails when a delivery arrives within `ms`. */
	expectNothing(ms: number): Promise<void>;
	abort(): void;
	/** Stops the way the core does: aborts, then calls `return()` on the iterator. */
	stop(): Promise<void>;
	/** Fails unless the iteration finishes within `ms`. */
	expectEnd(ms: number): Promise<void>;
};

type Scope = {
	driver(): Promise<Driver>;
	consume(driver: Driver, subscription: Subscription): Reader;
};

/**
 * Lists the conformance scenarios for one driver. Scenarios that do not apply to the driver's
 * capabilities come back with `skip` set to the reason.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/writing-a-driver/conformance.test.ts#conformance-node-test -->
 * ```ts
 * import { test } from 'node:test';
 *
 * import { conformanceScenarios } from 'broker-kit/conformance';
 * import { createMemoryServer, memory } from 'broker-kit/memory';
 *
 * // The in-memory driver stands in for yours. Every driver the suite creates must reach the same
 * // broker: these share one in-process server. Instances of an in-process driver of your own share
 * // whatever object holds its state; a networked driver opens a new client to the same server.
 * const server = createMemoryServer();
 *
 * for (const s of await conformanceScenarios({ createDriver: () => memory({ server }) })) {
 * 	test(s.name, { skip: s.skip ?? false, timeout: 30_000 }, s.run);
 * }
 * ```
 */
export async function conformanceScenarios(options: ConformanceOptions): Promise<Scenario[]> {
	const { createDriver, leaseMs = 1000, timeoutMs = 5000 } = options;
	const probe = await createDriver();
	const { capabilities: caps } = probe;
	const hasStats = typeof probe.stats === 'function';
	await probe.close();

	/** How long "nothing else arrives" is watched. */
	const quietMs = leaseMs / 2;
	/** Lease for scenarios that are not about leases: long enough to never expire during one. */
	const steadyLeaseMs = Math.min(caps.lease.maxMs, Math.max(leaseMs, timeoutMs) * 6);
	/**
	 * A retry delay longer than the lease: the lease must not fire while a retry is pending. Not a
	 * whole number, as jittered backoff gives: a driver must not lose it to rounding.
	 */
	const retryDelayMs = leaseMs * 1.5 + 0.25;
	/** "Far in the future" for delayed messages. */
	const farMs = Math.min(caps.maxDelayMs, 3_600_000);

	const timerOnly =
		caps.lease.kind === 'timer' ? undefined : "needs capabilities.lease.kind === 'timer'";
	const needsDelay =
		caps.maxDelayMs >= Math.max(retryDelayMs, 2 * timeoutMs)
			? undefined
			: `needs capabilities.maxDelayMs >= ${Math.max(retryDelayMs, 2 * timeoutMs)}`;

	const subscription = (
		topic: string,
		group: string,
		extra: Partial<Subscription> = {}
	): Subscription => ({
		topic,
		group,
		maxInFlight: 10,
		leaseMs: steadyLeaseMs,
		deadLetterTopic: deadLetterTopic(topic, group),
		...extra
	});
	const dlqSubscription = (topic: string, group: string) =>
		subscription(deadLetterTopic(topic, group), DEAD_LETTER_GROUP);

	/** Runs `body` with a scope that aborts every consumer and closes every driver afterwards. */
	const scoped = (body: (scope: Scope) => Promise<void>) => async () => {
		const drivers: Driver[] = [];
		const controllers: AbortController[] = [];
		const scope: Scope = {
			async driver() {
				const driver = await createDriver();
				drivers.push(driver);
				return driver;
			},
			consume(driver, sub) {
				const controller = new AbortController();
				controllers.push(controller);
				const where = `${sub.topic}/${sub.group}`;
				const iterator = driver.consume(sub, controller.signal)[Symbol.asyncIterator]();
				// A timed-out next() stays pending and is reused, so no delivery is ever dropped.
				let pending: Promise<IteratorResult<Delivery>> | undefined;
				const read = async (ms: number) => {
					pending ??= iterator.next();
					const result = await within(pending, ms);
					if (result !== TIMEOUT) pending = undefined;
					return result;
				};
				const reader: Reader = {
					async next(ms) {
						const result = await read(ms);
						if (result === TIMEOUT) return undefined;
						if (result.done) fail(`consume(${where}) finished unexpectedly`);
						return result.value;
					},
					async take(ms = timeoutMs) {
						return (
							(await reader.next(ms)) ?? fail(`expected a delivery on ${where} within ${ms} ms`)
						);
					},
					async collect(n, ms = timeoutMs) {
						const deadline = Date.now() + ms;
						const deliveries: Delivery[] = [];
						while (deliveries.length < n) {
							const delivery = await reader.next(deadline - Date.now());
							if (!delivery) {
								fail(
									`expected ${n} deliveries on ${where} within ${ms} ms, got ${deliveries.length}`
								);
							}
							deliveries.push(delivery);
						}
						return deliveries;
					},
					async expectNothing(ms) {
						const delivery = await reader.next(ms);
						if (delivery) {
							fail(
								`expected no delivery on ${where} for ${ms} ms, got message ${delivery.id} with attempt ${delivery.attempt}`
							);
						}
					},
					abort: () => controller.abort(),
					async stop() {
						controller.abort();
						await within(Promise.resolve(iterator.return?.()), timeoutMs);
					},
					async expectEnd(ms) {
						const result = await read(ms);
						if (result === TIMEOUT) fail(`consume(${where}) did not finish within ${ms} ms`);
						if (!result.done) fail(`consume(${where}) delivered message ${result.value.id}`);
					}
				};
				return reader;
			}
		};
		try {
			await body(scope);
		} finally {
			for (const controller of controllers) controller.abort();
			await within(Promise.allSettled(drivers.map(async (driver) => driver.close())), timeoutMs);
		}
	};

	const scenarios: Scenario[] = [];
	const add = (name: string, body: (scope: Scope) => Promise<void>, skip?: string) => {
		const run = scoped(body);
		scenarios.push(skip === undefined ? { name, run } : { name, run, skip });
	};

	add('publish then consume returns body and headers byte for byte', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const size = Math.min(256 * 1024, Math.floor(caps.maxMessageBytes / 2));
		const rich = message(topic, {
			headers: { 'x-unicode': 'Grüße, 世界 🚀', 'x-empty': '' },
			body: Uint8Array.from({ length: size }, (_, i) => i % 256)
		});
		const empty = message(topic, { body: new Uint8Array(0) });
		await driver.publish([rich, empty]);
		const reader = s.consume(driver, subscription(topic, group));
		const deliveries = await reader.collect(2);
		for (const sent of [rich, empty]) {
			const got =
				deliveries.find((d) => d.id === sent.id) ?? fail(`message ${sent.id} was not delivered`);
			assertHeaders(got.headers, sent.headers, `message ${sent.id}`);
			assertBytes(got.body, sent.body, `message ${sent.id}`);
			assertEqual(got.attempt, 1, 'attempt of a first delivery');
			assertEqual(
				typeof got.extend === 'function',
				caps.lease.extend,
				'Delivery.extend is present exactly when capabilities.lease.extend is true'
			);
			await got.ack();
		}
		await reader.expectNothing(quietMs);
	});

	add('a published message can be consumed by a driver created afterwards', async (s) => {
		const publisher = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(publisher, topic, group);
		const sent = message(topic);
		await publisher.publish([sent]);
		await publisher.close();
		const consumer = await s.driver();
		const got = await s.consume(consumer, subscription(topic, group)).take();
		assertEqual(got.id, sent.id, 'delivered id');
		await got.ack();
	});

	add('a batch publish delivers every message', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const sent = Array.from({ length: MANY }, () => message(topic));
		await driver.publish(sent);
		const reader = s.consume(driver, subscription(topic, group, { maxInFlight: MANY }));
		const deliveries = await reader.collect(MANY);
		sameIds(deliveries, sent, 'batch');
		await Promise.all(deliveries.map((d) => d.ack()));
		await reader.expectNothing(quietMs);
	});

	add(
		'every group declared before publishing gets the message once, a later group does not',
		async (s) => {
			const driver = await s.driver();
			const [topic, early1, early2, late] = [topicName(), groupName(), groupName(), groupName()];
			await ensure(driver, topic, early1, early2);
			const before = message(topic);
			await driver.publish([before]);
			await ensure(driver, topic, early1, early2, late);
			const after = message(topic);
			await driver.publish([after]);
			const check = async (group: string, expected: OutboundMessage[]) => {
				const reader = s.consume(driver, subscription(topic, group));
				const deliveries = await reader.collect(expected.length);
				sameIds(deliveries, expected, `group ${group}`);
				await Promise.all(deliveries.map((d) => d.ack()));
				await reader.expectNothing(quietMs);
			};
			await Promise.all([
				check(early1, [before, after]),
				check(early2, [before, after]),
				check(late, [after])
			]);
		}
	);

	add('a message with a group reaches that group only, also from another driver', async (s) => {
		const [publisher, consumer] = [await s.driver(), await s.driver()];
		const [topic, target, other] = [topicName(), groupName(), groupName()];
		await ensure(publisher, topic, target, other);
		const targeted = { ...message(topic), group: target };
		const everyone = message(topic);
		await publisher.publish([targeted, everyone]);
		const missing = { ...message(topic), group: groupName() };
		await noThrow('publish to a group that does not exist', () => publisher.publish([missing]));
		const check = async (group: string, expected: OutboundMessage[]) => {
			const reader = s.consume(consumer, subscription(topic, group));
			const deliveries = await reader.collect(expected.length);
			sameIds(deliveries, expected, `group ${group}`);
			for (const d of deliveries) assertEqual(d.attempt, 1, 'attempt of a targeted message');
			await Promise.all(deliveries.map((d) => d.ack()));
			await reader.expectNothing(quietMs);
		};
		await Promise.all([check(target, [targeted, everyone]), check(other, [everyone])]);
	});

	add('competing consumers in one group process every message exactly once', async (s) => {
		const [driverA, driverB] = [await s.driver(), await s.driver()];
		const [topic, group] = [topicName(), groupName()];
		await ensure(driverA, topic, group);
		const readers = [driverA, driverB].map((d) =>
			s.consume(d, subscription(topic, group, { maxInFlight: 5 }))
		);
		const seen = new Map<string, number>();
		const deadline = Date.now() + 2 * timeoutMs;
		const work = async (reader: Reader) => {
			while (seen.size < MANY && Date.now() < deadline) {
				const delivery = await reader.next(50);
				if (!delivery) continue;
				seen.set(delivery.id, (seen.get(delivery.id) ?? 0) + 1);
				assertEqual(delivery.attempt, 1, `attempt of ${delivery.id} acked within its lease`);
				await delivery.ack();
			}
		};
		const sent = Array.from({ length: MANY }, () => message(topic));
		await Promise.all([...readers.map(work), driverA.publish(sent)]);
		await Promise.all(readers.map((r) => r.expectNothing(quietMs)));
		assertEqual(seen.size, MANY, 'distinct messages processed');
		for (const [id, times] of seen) assertEqual(times, 1, `deliveries of ${id}`);
	});

	add('a consumer never holds more than maxInFlight unsettled deliveries', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		await driver.publish(Array.from({ length: 5 }, () => message(topic)));
		const reader = s.consume(driver, subscription(topic, group, { maxInFlight: 2 }));
		const [first, second] = await reader.collect(2);
		await reader.expectNothing(quietMs);
		await first!.ack();
		const third = await reader.take();
		await reader.expectNothing(quietMs);
		await Promise.all([second!.ack(), third.ack()]);
		const rest = await reader.collect(2);
		await reader.expectNothing(quietMs);
		await Promise.all(rest.map((d) => d.ack()));
	});

	add(
		'retry redelivers to the same group after the delay with attempt + 1, other groups do not get it again',
		async (s) => {
			const driver = await s.driver();
			const [topic, group, other] = [topicName(), groupName(), groupName()];
			await ensure(driver, topic, group, other);
			const sent = message(topic);
			await driver.publish([sent]);
			// The lease is shorter than the delay: a pending retry must not be redelivered by the lease.
			const reader = s.consume(driver, subscription(topic, group, { leaseMs }));
			const otherReader = s.consume(driver, subscription(topic, other));
			const [first, otherCopy] = await Promise.all([reader.take(), otherReader.take()]);
			await otherCopy.ack();
			const retriedAt = Date.now();
			await first.retry(retryDelayMs);
			const again = await reader.take(retryDelayMs + timeoutMs);
			const elapsed = Date.now() - retriedAt;
			assert(
				elapsed >= retryDelayMs - EARLY_MS,
				`retry(${retryDelayMs}) was redelivered after ${elapsed} ms`
			);
			assertEqual(again.id, sent.id, 'redelivered id');
			assertEqual(again.attempt, 2, 'attempt after retry');
			await again.ack();
			await Promise.all([reader.expectNothing(quietMs), otherReader.expectNothing(quietMs)]);
		},
		needsDelay
	);

	add(
		'a pending retry does not count towards maxInFlight',
		async (s) => {
			const driver = await s.driver();
			const [topic, group] = [topicName(), groupName()];
			await ensure(driver, topic, group);
			await driver.publish([message(topic)]);
			const reader = s.consume(driver, subscription(topic, group, { maxInFlight: 1 }));
			await (await reader.take()).retry(farMs);
			const next = message(topic);
			await driver.publish([next]);
			const got = await reader.take();
			assertEqual(got.id, next.id, 'delivered while a retry is pending');
			await got.ack();
		},
		needsDelay
	);

	add(
		'a pending retry survives closing the driver and reaches a new driver instance',
		async (s) => {
			const first = await s.driver();
			const [topic, group] = [topicName(), groupName()];
			await ensure(first, topic, group);
			const sent = message(topic);
			await first.publish([sent]);
			const reader = s.consume(first, subscription(topic, group));
			await (await reader.take()).retry(leaseMs);
			reader.abort();
			await first.close();
			const second = await s.driver();
			const got = await s.consume(second, subscription(topic, group)).take(leaseMs + timeoutMs);
			assertEqual(got.id, sent.id, 'redelivered id');
			assertEqual(got.attempt, 2, 'attempt after retry');
			await got.ack();
		},
		needsDelay
	);

	add('release redelivers right away with attempt + 1', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const sent = message(topic);
		await driver.publish([sent]);
		const reader = s.consume(driver, subscription(topic, group));
		await (await reader.take()).release();
		const again = await reader.take();
		assertEqual(again.id, sent.id, 'redelivered id');
		assertEqual(again.attempt, 2, 'attempt after release');
		await again.ack();
		await reader.expectNothing(quietMs);
	});

	add('attempt keeps growing across retry, retry and ack', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		await driver.publish([message(topic)]);
		const reader = s.consume(driver, subscription(topic, group));
		for (const attempt of [1, 2, 3]) {
			const delivery = await reader.take();
			assertEqual(delivery.attempt, attempt, `attempt of delivery ${attempt}`);
			await (attempt < 3 ? delivery.retry(0) : delivery.ack());
		}
		await reader.expectNothing(quietMs);
	});

	add('deadLetter moves the message to the dead-letter topic with the extra headers', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const sent = message(topic, { headers: { 'x-origin': 'conformance' } });
		await driver.publish([sent]);
		const reader = s.consume(driver, subscription(topic, group));
		await (await reader.take()).release();
		const second = await reader.take();
		assertEqual(second.attempt, 2, 'attempt before dead-lettering');
		const extra = { 'x-error': 'boom: ошибка', 'x-empty': '' };
		await second.deadLetter(extra);
		const dlq = s.consume(driver, dlqSubscription(topic, group));
		const dead = await dlq.take();
		assertEqual(dead.id, sent.id, 'dead-lettered id');
		assertHeaders(dead.headers, { ...sent.headers, ...extra }, 'dead-lettered message');
		assertBytes(dead.body, sent.body, 'dead-lettered message');
		assertEqual(dead.attempt, 1, 'attempt in the dead-letter topic');
		await dead.ack();
		await Promise.all([reader.expectNothing(quietMs), dlq.expectNothing(quietMs)]);
	});

	add(
		'notBefore holds a message back until the given time in every group',
		async (s) => {
			const driver = await s.driver();
			const [topic, group1, group2] = [topicName(), groupName(), groupName()];
			await ensure(driver, topic, group1, group2);
			const notBefore = Date.now() + leaseMs;
			const sent = message(topic, { notBefore });
			await driver.publish([sent]);
			await Promise.all(
				[group1, group2].map(async (group) => {
					const got = await s.consume(driver, subscription(topic, group)).take(leaseMs + timeoutMs);
					const early = notBefore - Date.now();
					assert(early <= EARLY_MS, `group ${group} got the message ${early} ms before notBefore`);
					assertEqual(got.id, sent.id, 'delayed id');
					assertEqual(got.attempt, 1, 'attempt of a delayed message');
					await got.ack();
				})
			);
		},
		needsDelay
	);

	add(
		'messages delayed far in the future do not block an immediate one',
		async (s) => {
			const driver = await s.driver();
			const [topic, group] = [topicName(), groupName()];
			await ensure(driver, topic, group);
			const notBefore = Date.now() + farMs;
			await driver.publish(Array.from({ length: 20 }, () => message(topic, { notBefore })));
			const now = message(topic);
			await driver.publish([now]);
			const reader = s.consume(driver, subscription(topic, group, { maxInFlight: 1 }));
			const got = await reader.take();
			assertEqual(got.id, now.id, 'delivered id');
			await got.ack();
			await reader.expectNothing(quietMs);
		},
		needsDelay
	);

	add(
		'a delivery left unsettled by a crashed consumer reaches a new driver with attempt + 1',
		async (s) => {
			const crashed = await s.driver();
			const [topic, group] = [topicName(), groupName()];
			await ensure(crashed, topic, group);
			const sent = message(topic);
			await crashed.publish([sent]);
			const first = await s.consume(crashed, subscription(topic, group, { leaseMs })).take();
			assertEqual(first.attempt, 1, 'first attempt');
			// A crash: no settle, no abort (abort would release gracefully). Timer leases bring the
			// message back after leaseMs, connection leases when the connection closes.
			await crashed.close();
			const survivor = await s.driver();
			const reader = s.consume(survivor, subscription(topic, group, { leaseMs }));
			const again = await reader.take(leaseMs + timeoutMs);
			assertEqual(again.id, sent.id, 'redelivered id');
			assertEqual(again.attempt, 2, 'attempt after a crash');
			await again.ack();
			await reader.expectNothing(quietMs);
		}
	);

	add(
		'an unsettled delivery goes to another consumer once the lease expires, not before',
		async (s) => {
			const [driverA, driverB] = [await s.driver(), await s.driver()];
			const [topic, group] = [topicName(), groupName()];
			await ensure(driverA, topic, group);
			const sent = message(topic);
			await driverA.publish([sent]);
			const sub = subscription(topic, group, { leaseMs, maxInFlight: 1 });
			const first = await s.consume(driverA, sub).take();
			const takenAt = Date.now();
			const readerB = s.consume(driverB, sub);
			const again = await readerB.take(leaseMs + timeoutMs);
			const elapsed = Date.now() - takenAt;
			assert(elapsed >= leaseMs - EARLY_MS, `redelivered ${elapsed} ms into a ${leaseMs} ms lease`);
			assertEqual(again.id, first.id, 'redelivered id');
			assertEqual(again.attempt, 2, 'attempt after an expired lease');
			await again.ack();
			await readerB.expectNothing(quietMs);
		},
		timerOnly
	);

	add(
		'a reader with keepGroupLease does not shorten the lease of another consumer',
		async (s) => {
			const [driverA, driverB] = [await s.driver(), await s.driver()];
			const [topic, group] = [topicName(), groupName()];
			await ensure(driverA, topic, group);
			const [held, next] = [message(topic), message(topic)];
			await driverA.publish([held]);
			const readerA = s.consume(driverA, subscription(topic, group, { maxInFlight: 1 }));
			const first = await readerA.take();
			const readerB = s.consume(
				driverB,
				subscription(topic, group, { leaseMs, maxInFlight: 2, keepGroupLease: true })
			);
			await driverA.publish([next]);
			const other = await readerB.take();
			assertEqual(other.id, next.id, 'id of the message nobody holds');
			await other.ack();
			// Long enough for a lease of `leaseMs` to run out and for the backend to notice.
			await readerB.expectNothing(leaseMs * 2.5);
			await first.ack();
		},
		timerOnly
	);

	add(
		'extend keeps a delivery from being redelivered',
		async (s) => {
			const [driverA, driverB] = [await s.driver(), await s.driver()];
			const [topic, group] = [topicName(), groupName()];
			await ensure(driverA, topic, group);
			await driverA.publish([message(topic)]);
			const sub = subscription(topic, group, { leaseMs, maxInFlight: 1 });
			const held = await s.consume(driverA, sub).take();
			assert(held.extend, 'Delivery.extend is missing although capabilities.lease.extend is true');
			const readerB = s.consume(driverB, sub);
			const holdMs = 2 * leaseMs;
			const keepAlive = async () => {
				for (const end = Date.now() + holdMs; Date.now() < end;) {
					await sleep(leaseMs / 4);
					await held.extend!();
				}
			};
			await Promise.all([readerB.expectNothing(holdMs), keepAlive()]);
			await held.ack();
			await readerB.expectNothing(quietMs);
		},
		timerOnly ?? (caps.lease.extend ? undefined : 'needs capabilities.lease.extend')
	);

	add(
		'a settle after the lease expired does not affect the redelivered copy',
		async (s) => {
			const [driverA, driverB] = [await s.driver(), await s.driver()];
			const [topic, group] = [topicName(), groupName()];
			await ensure(driverA, topic, group);
			const sent = message(topic);
			await driverA.publish([sent]);
			const sub = subscription(topic, group, { leaseMs, maxInFlight: 1 });
			const readerA = s.consume(driverA, sub);
			const stale = await readerA.take();
			const readerB = s.consume(driverB, sub);
			const current = await readerB.take(leaseMs + timeoutMs);
			assertEqual(current.attempt, 2, 'attempt after an expired lease');
			await noThrow('a late ack()', () => stale.ack());
			readerA.abort();
			// Had the late ack removed the message, this release would bring nothing back.
			await current.release();
			const again = await readerB.take();
			assertEqual(again.id, sent.id, 'redelivered id');
			assertEqual(again.attempt, 3, 'attempt after release');
			await again.ack();
			await readerB.expectNothing(quietMs);
		},
		timerOnly
	);

	add(
		'a late retry or deadLetter neither duplicates the message nor dead-letters it',
		async (s) => {
			const [driverA, driverB] = [await s.driver(), await s.driver()];
			const [topic, group] = [topicName(), groupName()];
			await ensure(driverA, topic, group);
			const sent = [message(topic), message(topic)] as const;
			await driverA.publish([...sent]);
			const readerA = s.consume(driverA, subscription(topic, group, { leaseMs, maxInFlight: 2 }));
			const stale = await readerA.collect(2);
			const readerB = s.consume(driverB, subscription(topic, group, { leaseMs, maxInFlight: 4 }));
			const current = await readerB.collect(2, leaseMs + timeoutMs);
			for (const d of current) assertEqual(d.attempt, 2, 'attempt after an expired lease');
			await noThrow('a late retry()', () => stale[0]!.retry(0));
			await noThrow('a late deadLetter()', () => stale[1]!.deadLetter({ 'x-error': 'late' }));
			readerA.abort();
			const dlq = s.consume(driverB, dlqSubscription(topic, group));
			await Promise.all([readerB.expectNothing(quietMs), dlq.expectNothing(quietMs)]);
			await Promise.all(current.map((d) => d.ack()));
			await readerB.expectNothing(quietMs);
		},
		timerOnly
	);

	add('a second settle call on the same delivery is a no-op', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const [acked, released] = [message(topic), message(topic)];
		await driver.publish([acked, released]);
		const reader = s.consume(driver, subscription(topic, group));
		const deliveries = await reader.collect(2);
		const byId = (m: OutboundMessage) =>
			deliveries.find((d) => d.id === m.id) ?? fail(`message ${m.id} was not delivered`);
		const first = byId(acked);
		await first.ack();
		await noThrow('ack() after ack()', () => first.ack());
		await noThrow('retry() after ack()', () => first.retry(0));
		await noThrow('release() after ack()', () => first.release());
		await noThrow('deadLetter() after ack()', () => first.deadLetter({}));
		const second = byId(released);
		await second.release();
		await noThrow('ack() after release()', () => second.ack());
		const again = await reader.take();
		assertEqual(again.id, released.id, 'a released message comes back despite a second ack()');
		assertEqual(again.attempt, 2, 'attempt after release');
		await again.ack();
		const dlq = s.consume(driver, dlqSubscription(topic, group));
		await Promise.all([reader.expectNothing(quietMs), dlq.expectNothing(quietMs)]);
	});

	add('aborting the signal ends the iteration and releases unsettled deliveries', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const sent = Array.from({ length: 3 }, () => message(topic));
		await driver.publish(sent);
		const reader = s.consume(driver, subscription(topic, group, { maxInFlight: 3 }));
		await reader.collect(3);
		// Leaves a next() call waiting, which the abort has to finish.
		await reader.expectNothing(quietMs);
		reader.abort();
		await reader.expectEnd(timeoutMs);
		const again = await s.consume(driver, subscription(topic, group)).collect(3);
		sameIds(again, sent, 'released');
		for (const d of again) assertEqual(d.attempt, 2, `attempt of released ${d.id}`);
		await Promise.all(again.map((d) => d.ack()));
	});

	add('settling or extending a delivery after close changes nothing', async (s) => {
		const [driverA, driverB] = [await s.driver(), await s.driver()];
		const [topic, group] = [topicName(), groupName()];
		await ensure(driverA, topic, group);
		const sent = message(topic);
		await driverA.publish([sent]);
		const delivery = await s.consume(driverA, subscription(topic, group, { leaseMs })).take();
		await driverA.close();
		await delivery.extend?.();
		await delivery.ack();
		// Not acknowledged: it comes back to another driver once the lease or the connection ends.
		const again = await s
			.consume(driverB, subscription(topic, group, { leaseMs }))
			.take(leaseMs + timeoutMs);
		assertEqual(again.id, sent.id, 'redelivered message');
		await again.ack();
	});

	add('a consumer stopped mid-read hands back what it fetched but did not deliver', async (s) => {
		const driver = await s.driver();
		const [topic, group] = [topicName(), groupName()];
		await ensure(driver, topic, group);
		const sent = Array.from({ length: 3 }, () => message(topic));
		await driver.publish(sent);
		const reader = s.consume(driver, subscription(topic, group, { maxInFlight: 3 }));
		await reader.take();
		// A driver that reads in batches holds the other two by now, between yields. The pause lets
		// them arrive: messages still on the wire when it stops come back with the lease instead.
		await sleep(quietMs);
		await reader.stop();
		// Within timeoutMs, far below the lease: none of the three waits for it to expire.
		const again = await s.consume(driver, subscription(topic, group)).collect(3);
		sameIds(again, sent, 'handed back');
		await Promise.all(again.map((d) => d.ack()));
	});

	add(
		'a repeated dedupKey within the window yields one delivery per group',
		async (s) => {
			const driver = await s.driver();
			const [topic, group1, group2] = [topicName(), groupName(), groupName()];
			await ensure(driver, topic, group1, group2);
			const [key, otherKey] = [uid(), uid()];
			const first = message(topic, { dedupKey: key });
			const different = message(topic, { dedupKey: otherKey });
			await driver.publish([first]);
			await driver.publish([message(topic, { dedupKey: key })]);
			await driver.publish([different]);
			await Promise.all(
				[group1, group2].map(async (group) => {
					const reader = s.consume(driver, subscription(topic, group));
					const deliveries = await reader.collect(2);
					sameIds(deliveries, [first, different], `group ${group}`);
					await Promise.all(deliveries.map((d) => d.ack()));
					await reader.expectNothing(quietMs);
				})
			);
		},
		caps.dedup ? undefined : 'needs capabilities.dedup'
	);

	add('ensure is idempotent and safe to call concurrently', async (s) => {
		const [driverA, driverB] = [await s.driver(), await s.driver()];
		const [topic, group1, group2] = [topicName(), groupName(), groupName()];
		const topology = { topics: [{ name: topic, groups: [group1, group2] }] };
		await Promise.all([driverA, driverB, driverA, driverB].map((d) => d.ensure(topology)));
		const sent = message(topic);
		await driverB.publish([sent]);
		await driverA.ensure(topology);
		await driverB.ensure(topology);
		await Promise.all(
			[group1, group2].map(async (group) => {
				const reader = s.consume(driverA, subscription(topic, group));
				const got = await reader.take();
				assertEqual(got.id, sent.id, `group ${group} delivered id`);
				await got.ack();
				await reader.expectNothing(quietMs);
			})
		);
	});

	add(
		'stats count waiting, in-flight and delayed messages',
		async (s) => {
			const driver = await s.driver();
			const [topic, group] = [topicName(), groupName()];
			await ensure(driver, topic, group);
			const delayed = needsDelay === undefined ? 1 : 0;
			await driver.publish([
				message(topic),
				message(topic),
				...(delayed ? [message(topic, { notBefore: Date.now() + farMs })] : [])
			]);
			// Optional counters are checked only when the driver reports them.
			const expectStats = (waiting: number, inFlight: number, what: string) =>
				eventually(async () => {
					const stats = await driver.stats!(topic, group);
					const shown = (value: number | undefined, expected: number) =>
						value === undefined ? '-' : expected;
					const actual = [stats.waiting, stats.inFlight ?? '-', stats.delayed ?? '-'].join('/');
					assertEqual(
						actual,
						[waiting, shown(stats.inFlight, inFlight), shown(stats.delayed, delayed)].join('/'),
						`waiting/inFlight/delayed ${what}`
					);
				}, timeoutMs);
			await expectStats(2, 0, 'after publishing');
			const reader = s.consume(driver, subscription(topic, group, { maxInFlight: 1 }));
			const got = await reader.take();
			await expectStats(1, 1, 'with one delivery in flight');
			await got.ack();
			await expectStats(1, 0, 'after ack');
		},
		hasStats ? undefined : 'the driver does not implement stats'
	);

	scenarios.push({
		name: 'assertName accepts valid names and rejects invalid ones',
		async run() {
			for (const name of ['a', '0', 'orders.created_v2-x', 'x'.repeat(100)]) {
				assertName('topic', name);
			}
			assertName('group', 'billing_v2-eu');
			// A dot in a group name would make two dead-letter topic names collide.
			for (const name of [
				'',
				'Upper',
				'-dash',
				'.dot',
				'a.b',
				'a b',
				'a/b',
				'ü',
				'x'.repeat(101)
			]) {
				let threw = false;
				try {
					assertName('group', name);
				} catch {
					threw = true;
				}
				assert(threw, `assertName must reject ${JSON.stringify(name)}`);
			}
		}
	});

	return scenarios;
}
