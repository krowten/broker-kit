import { describe, expect, test } from 'bun:test';

import { resolveBackoff } from './backoff.ts';

describe('resolveBackoff', () => {
	test('exponential options grow by the factor and stop at maxMs', () => {
		const next = resolveBackoff({ baseMs: 100, factor: 3, maxMs: 500, jitter: false }, 5, 10_000);
		expect([1, 2, 3, 4].map(next)).toEqual([100, 300, 500, 500]);
	});

	test('full jitter picks a delay between zero and the computed one', () => {
		const next = resolveBackoff({ baseMs: 100 }, 5, 10_000);
		const delays = Array.from({ length: 50 }, () => next(3));
		for (const ms of delays) {
			expect(ms).toBeGreaterThanOrEqual(0);
			expect(ms).toBeLessThanOrEqual(400);
		}
		expect(new Set(delays).size).toBeGreaterThan(1);
	});

	test('a delay above the driver limit fails up front and names it', () => {
		expect(() => resolveBackoff({ baseMs: 1000 }, 5, 5000)).toThrow(/maxDelayMs/);
		expect(() => resolveBackoff({ baseMs: 1000 }, 3, 5000)).not.toThrow();
	});

	test('a function that returns a negative or non-finite delay is rejected', () => {
		for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
			expect(() => resolveBackoff(() => bad, 3, 5000)).toThrow(/finite delay >= 0/);
		}
	});

	test('options that are negative or not finite are rejected, even with one attempt', () => {
		for (const bad of [
			{ baseMs: -1 },
			{ factor: Number.NaN },
			{ maxMs: Number.POSITIVE_INFINITY }
		]) {
			expect(() => resolveBackoff(bad, 1, 5000)).toThrow(/finite number >= 0/);
		}
	});

	test('a huge maxAttempts is checked at once', () => {
		const started = performance.now();
		expect(() => resolveBackoff({}, 1e9, 300_000)).not.toThrow();
		expect(() => resolveBackoff({ factor: 0.5, baseMs: 10_000 }, 1e9, 5000)).toThrow(
			/backoff\(1\)/
		);
		expect(() => resolveBackoff(() => 1, 1e9, 5000)).not.toThrow();
		expect(performance.now() - started).toBeLessThan(100);
	});

	test('a function that turns invalid after the up-front probe fails when it is called', () => {
		let calls = 0;
		const next = resolveBackoff(() => (++calls > 2 ? -5 : 10), 3, 5000);
		expect(() => next(1)).toThrow(/finite delay >= 0/);
	});
});
