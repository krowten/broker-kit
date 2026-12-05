import { expect, test } from 'bun:test';

import { memory } from './memory/index.ts';
import { nats } from './nats/index.ts';
import { postgres } from './postgres/index.ts';
import { redis } from './redis/index.ts';

// The factories do not connect, so a stand-in client is enough to reach the option checks.
const none = {} as never;

test('driver durations must be a whole number of ms above 0 that a timer can wait', () => {
	for (const value of [0, -1, Number.NaN, Infinity, 100.5, 2 ** 31]) {
		const message = /must be a whole number of ms above 0 and up to 2147483647/;
		expect(() => memory({ dedupWindowMs: value })).toThrow(message);
		expect(() => nats({ connection: none, dedupWindowMs: value })).toThrow(message);
		expect(() => postgres({ pool: none, pollIntervalMs: value })).toThrow(message);
		expect(() => postgres({ pool: none, dedupWindowMs: value })).toThrow(message);
		expect(() => redis({ client: none, pollIntervalMs: value })).toThrow(message);
		expect(() => redis({ client: none, dedupWindowMs: value })).toThrow(message);
	}
});

test('a pg pool of one connection is rejected while notify is on', () => {
	const pool = { options: { max: 1 } } as never;
	expect(() => postgres({ pool })).toThrow(/max 1.*LISTEN/);
	expect(() => postgres({ pool, notify: false })).not.toThrow();
});
