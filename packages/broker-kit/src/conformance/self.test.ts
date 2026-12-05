import type { Delivery, Driver, Subscription } from '../driver.ts';

import { expect, test } from 'bun:test';

import { createMemoryServer, memory } from '../drivers/memory/index.ts';
import { conformanceScenarios } from './index.ts';

type Break = (driver: Driver) => Driver;

const mapDeliveries =
	(map: (delivery: Delivery, sub: Subscription, driver: Driver) => Delivery): Break =>
	(driver) => ({
		...driver,
		async *consume(sub, signal) {
			for await (const delivery of driver.consume(sub, signal)) yield map(delivery, sub, driver);
		}
	});

const resetsAttempt = mapDeliveries((delivery) => ({ ...delivery, attempt: 1 }));

// Acks every delivery just before its lease runs out, as if the backend dropped it on expiry.
const losesOnLeaseExpiry: Break = (driver) => {
	const timers = new Set<ReturnType<typeof setTimeout>>();
	const broken = mapDeliveries((delivery, sub) => {
		const timer = setTimeout(() => void delivery.ack(), Math.max(sub.leaseMs - 20, 0));
		timers.add(timer);
		const settled =
			<A extends unknown[]>(settle: (...args: A) => Promise<void>) =>
			(...args: A) => {
				clearTimeout(timer);
				return settle(...args);
			};
		return {
			...delivery,
			ack: settled(delivery.ack),
			retry: settled(delivery.retry),
			deadLetter: settled(delivery.deadLetter),
			release: settled(delivery.release)
		};
	})(driver);
	return {
		...broken,
		async close() {
			for (const timer of timers) clearTimeout(timer);
			await driver.close();
		}
	};
};

// Retries by acking and publishing again, which reaches every group of the topic.
const retriesToEveryGroup = mapDeliveries((delivery, sub, driver) => ({
	...delivery,
	async retry(delayMs) {
		await delivery.ack();
		const { id, headers, body } = delivery;
		await driver.publish([
			{ id, topic: sub.topic, headers, body, notBefore: Date.now() + delayMs }
		]);
	}
}));

const ignoresMaxInFlight: Break = (driver) => ({
	...driver,
	consume: (sub, signal) => driver.consume({ ...sub, maxInFlight: sub.maxInFlight + 1 }, signal)
});

const cases: Array<[string, Break, string]> = [
	[
		'resets attempt to 1 on redelivery',
		resetsAttempt,
		'release redelivers right away with attempt + 1'
	],
	[
		'loses the message when the lease expires',
		losesOnLeaseExpiry,
		'an unsettled delivery goes to another consumer once the lease expires, not before'
	],
	[
		'delivers retries to every group',
		retriesToEveryGroup,
		'retry redelivers to the same group after the delay with attempt + 1, other groups do not get it again'
	],
	[
		'ignores maxInFlight',
		ignoresMaxInFlight,
		'a consumer never holds more than maxInFlight unsettled deliveries'
	]
];

/** Runs every applicable scenario concurrently against a broken memory driver; returns the failures. */
async function failed(
	breakDriver: Break,
	capabilities: Partial<Driver['capabilities']> = {}
): Promise<Array<{ name: string; message: string }>> {
	const server = createMemoryServer();
	const scenarios = await conformanceScenarios({
		createDriver: () => {
			const driver = breakDriver(memory({ server }));
			return { ...driver, capabilities: { ...driver.capabilities, ...capabilities } };
		},
		leaseMs: 200,
		timeoutMs: 1000
	});
	const results = await Promise.all(
		scenarios
			.filter((s) => !s.skip)
			.map((s) =>
				s.run().then(
					() => undefined,
					(error: unknown) => ({
						name: s.name,
						message: error instanceof Error ? error.message : String(error)
					})
				)
			)
	);
	return results.filter((result) => result !== undefined);
}

const failures = async (breakDriver: Break) => (await failed(breakDriver)).map((f) => f.name);

// Without this baseline the failures below could come from the settings rather than the breakage.
test('the unbroken memory driver passes under the same settings', async () => {
	expect(await failures((driver) => driver)).toEqual([]);
}, 30_000);

for (const [label, breakDriver, expectedFailure] of cases) {
	test(`the suite catches a driver that ${label}`, async () => {
		expect(await failures(breakDriver)).toContain(expectedFailure);
	}, 30_000);
}

test('the suite reports the byte where a delivered body differs', async () => {
	const corrupts = mapDeliveries((delivery) => ({
		...delivery,
		body: delivery.body.map((byte, i) => (i === 1 ? byte ^ 1 : byte))
	}));
	const messages = (await failed(corrupts)).map((f) => f.message);
	expect(messages.some((m) => /body differs at byte 1/.test(m))).toBe(true);
}, 30_000);

test('the suite reports a settle call that throws when it must be a no-op', async () => {
	const throwsOnLateAck = mapDeliveries((delivery) => {
		let acked = false;
		return {
			...delivery,
			async ack() {
				if (acked) throw new Error('already acked');
				acked = true;
				await delivery.ack();
			}
		};
	});
	const messages = (await failed(throwsOnLateAck)).map((f) => f.message);
	expect(
		messages.some((m) => /ack\(\) after ack\(\) must not throw, it threw: already acked/.test(m))
	).toBe(true);
}, 30_000);

test('stats that settle late pass, and stats that never settle fail', async () => {
	const lagging: Break = (driver) => {
		let calls = 0;
		return {
			...driver,
			stats: async (topic, group) =>
				++calls % 3 === 0 ? driver.stats!(topic, group) : { waiting: 99, inFlight: 99, delayed: 99 }
		};
	};
	const frozen: Break = (driver) => ({
		...driver,
		stats: async () => ({ waiting: 99, inFlight: 99, delayed: 99 })
	});
	const name = 'stats count waiting, in-flight and delayed messages';
	expect(await failures(lagging)).not.toContain(name);
	expect(await failures(frozen)).toContain(name);
}, 30_000);

test('scenarios that need long delays are skipped, with the reason, on a short maxDelayMs', async () => {
	const scenarios = await conformanceScenarios({
		createDriver: () => {
			const driver = memory();
			return { ...driver, capabilities: { ...driver.capabilities, maxDelayMs: 10 } };
		},
		leaseMs: 200,
		timeoutMs: 1000
	});
	const skipped = scenarios.filter((s) => s.skip?.includes('capabilities.maxDelayMs >='));
	expect(skipped.length).toBeGreaterThan(0);
});
