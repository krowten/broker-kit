// What every driver page promises, run through the driver the page's setup snippet built: a job,
// a delayed job, deduplication where the driver has it, and an event fanned out to two groups.
import type { Driver } from 'broker-kit';

import assert from 'node:assert/strict';

import { createBus, defineEvent, defineJob } from 'broker-kit';
import { z } from 'zod';

import { until } from '../wait.ts';

export async function exercise(driver: Driver, name: string) {
	const job = defineJob({ name: `usage.${name}.job`, schema: z.object({ n: z.number() }) });
	const event = defineEvent({ type: `usage.${name}.event`, schema: z.object({ id: z.string() }) });
	const bus = createBus({ driver, source: `usage-${name}` });

	const handled: number[] = [];
	const worker = bus.work(job, async ({ n }) => void handled.push(n));
	const billing: string[] = [];
	const mail: string[] = [];
	const subscribers = [
		bus.subscribe(event, 'billing', async ({ id }) => void billing.push(id)),
		bus.subscribe(event, 'mail', async ({ id }) => void mail.push(id))
	];
	await Promise.all([worker.ready, ...subscribers.map((s) => s.ready)]);

	await bus.enqueue(job, { n: 1 });
	await until(() => handled.includes(1), 'the job', 10_000);

	const started = Date.now();
	await bus.enqueue(job, { n: 2 }, { delayMs: 1500 });
	await until(() => handled.includes(2), 'the delayed job', 15_000);
	assert.ok(Date.now() - started >= 1400, 'the delayed job waited');

	if (driver.capabilities.dedup) {
		await bus.enqueue(job, { n: 3 }, { dedupKey: 'once', delayMs: 500 });
		await bus.enqueue(job, { n: 3 }, { dedupKey: 'once', delayMs: 500 });
		await until(() => handled.includes(3), 'the deduplicated job', 10_000);
		await new Promise((resolve) => setTimeout(resolve, 1000));
		assert.equal(handled.filter((n) => n === 3).length, 1, 'the second send was dropped');
	} else {
		await assert.rejects(bus.enqueue(job, { n: 3 }, { dedupKey: 'once' }));
	}

	await bus.publish(event, { id: 'e-1' });
	await until(() => billing.length > 0 && mail.length > 0, 'both groups', 10_000);
	assert.deepEqual([billing, mail], [['e-1'], ['e-1']]);

	await bus.close();
}
