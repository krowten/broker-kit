// Recipe: a job that runs every period, on any number of replicas, once per period.
import type { Bus } from 'broker-kit';

import assert from 'node:assert/strict';

import { createBus, defineJob } from 'broker-kit';
import { createMemoryServer, memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from '../wait.ts';

// #region periodic-contract
const cleanup = defineJob({
	name: 'sessions.cleanup',
	schema: z.object({ slot: z.number().int() })
});
// #endregion

// A minute in production; the stand runs it faster.
const PERIOD_MS = 300;
const runs: number[] = [];
const sessions = { deleteExpired: async (slot: number) => void runs.push(slot) };

/** One replica of the service: every replica runs the same code. */
async function startReplica(bus: Bus) {
	// #region periodic-schedule
	const nextSlot = (now: number) => (Math.floor(now / PERIOD_MS) + 1) * PERIOD_MS;
	const schedule = (slot: number) =>
		bus.enqueue(cleanup, { slot }, { at: slot, dedupKey: `sessions.cleanup:${slot}` });

	bus.work(cleanup, async ({ slot }) => {
		// Schedule the next run first, so a failing run does not end the chain. A slot run late (the
		// service was down) is followed by the next slot still ahead, not by the ones it missed.
		await schedule(Math.max(slot + PERIOD_MS, nextSlot(Date.now())));
		await sessions.deleteExpired(slot);
	});

	// On start: every replica asks for the next slot, the dedup key keeps one.
	await schedule(nextSlot(Date.now()));
	// #endregion
}

// Three replicas sharing one broker, the third starting late.
const server = createMemoryServer();
const replica = () => createBus({ driver: memory({ server, dedupWindowMs: 10 * PERIOD_MS }) });
const buses = [replica(), replica(), replica()];
await startReplica(buses[0]!);
await startReplica(buses[1]!);
await until(() => runs.length >= 2, 'two slots');
await startReplica(buses[2]!);
await until(() => runs.length >= 6, 'six slots');

await Promise.all(buses.map((bus) => bus.close()));
// Every slot ran once, and the slots follow each other without a gap.
assert.equal(new Set(runs).size, runs.length, `a slot ran twice: ${runs.join(', ')}`);
const sorted = [...runs].sort((a, b) => a - b);
for (let i = 1; i < sorted.length; i++) assert.equal(sorted[i]! - sorted[i - 1]!, PERIOD_MS);
console.log('recipes/periodic: ok');
