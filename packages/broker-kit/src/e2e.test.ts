// The same application code over every driver: the core on top of real brokers from compose.yaml.
// The conformance suite checks drivers alone; this file checks that the core and a driver agree.

import type { RedisClientType, RedisClusterType } from 'redis';
import type { DeadLetter } from './core/bus.ts';
import type { Driver } from './driver.ts';

import { afterAll, describe, expect, test } from 'bun:test';
import { jetstreamManager } from '@nats-io/jetstream';
import { connect as connectNats } from '@nats-io/transport-node';
import { Pool } from 'pg';
import { createClient, createCluster } from 'redis';
import rhea from 'rhea';
import { z } from 'zod';

import { createBus, defineEvent, defineJob, NonRetryableError } from './index.ts';
import { memory } from './drivers/memory/index.ts';
import { nats } from './drivers/nats/index.ts';
import { postgres } from './drivers/postgres/index.ts';
import { rabbitmq } from './drivers/rabbitmq/index.ts';
import { redis } from './drivers/redis/index.ts';

const {
	DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit',
	AMQP_URL = 'amqp://broker_kit:broker_kit@localhost:5672',
	AMQP_MANAGEMENT_URL = 'http://broker_kit:broker_kit@localhost:15672',
	NATS_URL = 'nats://localhost:4222',
	REDIS_URL = 'redis://localhost:6379',
	REDIS_CLUSTER_URL = 'redis://localhost:7001'
} = process.env;

const run = crypto.randomUUID().replaceAll('-', '').slice(0, 8);
const cleanups: Array<() => Promise<unknown>> = [];

afterAll(async () => {
	for (const cleanup of cleanups.reverse()) await cleanup().catch(() => {});
});

const drivers: Record<string, () => Promise<Driver>> = {
	memory: async () => memory(),
	postgres: async () => {
		const schema = `bk_e2e_${run}`;
		const pool = new Pool({ connectionString: DATABASE_URL, max: 8 });
		cleanups.push(async () => {
			await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
			await pool.end();
		});
		return postgres({ pool, schema, pollIntervalMs: 200 });
	},
	rabbitmq: async () => {
		const prefix = `bke${run}`;
		cleanups.push(async () => {
			const { username, password, origin } = new URL(AMQP_MANAGEMENT_URL);
			const headers = { authorization: `Basic ${btoa(`${username}:${password}`)}` };
			for (const kind of ['queues', 'exchanges']) {
				const response = await fetch(`${origin}/api/${kind}/%2F`, { headers });
				for (const { name } of (await response.json()) as Array<{ name: string }>) {
					if (!name.startsWith(`${prefix}.`)) continue;
					const path = `${origin}/api/${kind}/%2F/${encodeURIComponent(name)}`;
					await fetch(path, { method: 'DELETE', headers });
				}
			}
		});
		const { hostname: host, port, username, password } = new URL(AMQP_URL);
		return rabbitmq({
			connect: () => rhea.connect({ host, port: Number(port || 5672), username, password }),
			prefix
		});
	},
	nats: async () => {
		const prefix = `bke${run}`;
		const connection = await connectNats({ servers: NATS_URL });
		cleanups.push(async () => {
			const jsm = await jetstreamManager(connection);
			for await (const stream of jsm.streams.list()) {
				if (stream.config.name.startsWith(`${prefix}_`))
					await jsm.streams.delete(stream.config.name);
			}
			await connection.close();
		});
		return nats({ connection, prefix });
	},
	redis: async () => {
		const prefix = `bk-e2e-${run}`;
		const client = createClient({ url: REDIS_URL }) as RedisClientType;
		client.on('error', () => {});
		await client.connect();
		cleanups.push(async () => {
			for await (const keys of client.scanIterator({ MATCH: `${prefix}:*`, COUNT: 1000 })) {
				if (keys.length) await client.unlink(keys);
			}
			await client.close();
		});
		return redis({ client, prefix, pollIntervalMs: 200 });
	},
	'redis-cluster': async () => {
		const prefix = `bk-e2e-${run}`;
		const cluster = createCluster({ rootNodes: [{ url: REDIS_CLUSTER_URL }] }) as RedisClusterType;
		cluster.on('error', () => {});
		await cluster.connect();
		cleanups.push(async () => {
			for (const master of cluster.masters) {
				const node = await cluster.nodeClient(master);
				for await (const keys of node.scanIterator({ MATCH: `${prefix}:*`, COUNT: 1000 })) {
					for (const key of keys) await node.unlink(key);
				}
			}
			await cluster.close();
		});
		return redis({ client: cluster, prefix, pollIntervalMs: 200 });
	}
};

const quickBackoff = { baseMs: 100, factor: 1, maxMs: 100, jitter: false };

/** Resolves when `count` values were pushed, or rejects after `ms`. */
function collector<T>(count: number, ms = 10_000) {
	const items: T[] = [];
	let resolve = () => {};
	const done = new Promise<void>((r) => (resolve = r));
	const timeout = new Promise<never>((_, reject) =>
		setTimeout(() => reject(new Error(`expected ${count} items, got ${items.length}`)), ms)
	);
	return {
		items,
		push(item: T) {
			items.push(item);
			if (items.length === count) resolve();
		},
		wait: () => Promise.race([done, timeout])
	};
}

for (const [name, createDriver] of Object.entries(drivers)) {
	describe(`${name}: the core over the driver`, async () => {
		const bus = createBus({ driver: await createDriver(), source: 'e2e-test', onError: () => {} });
		cleanups.push(() => bus.close());
		const topic = (what: string) => `e2e.${run}.${what}`;

		test('a job that fails twice succeeds on the third attempt', async () => {
			const job = defineJob({ name: topic('flaky'), schema: z.object({ n: z.number() }) });
			const attempts = collector<number>(3);
			const worker = bus.work(
				job,
				(payload, ctx) => {
					expect(payload).toEqual({ n: 7 });
					attempts.push(ctx.attempt);
					if (ctx.attempt < 3) throw new Error('not yet');
				},
				{ backoff: quickBackoff }
			);
			await worker.ready;
			await bus.enqueue(job, { n: 7 });
			await attempts.wait();
			expect(attempts.items).toEqual([1, 2, 3]);
			await worker.close();
		}, 20_000);

		test('a job that keeps failing ends in the dead-letter topic with the reason', async () => {
			const job = defineJob({ name: topic('broken'), schema: z.object({ n: z.number() }) });
			const worker = bus.work(
				job,
				() => {
					throw new Error('boom');
				},
				{ maxAttempts: 2, backoff: quickBackoff }
			);
			const letters = collector<Pick<DeadLetter, 'reason' | 'error' | 'attempts'>>(1);
			const dlq = bus.deadLetters(job).consume((letter) => {
				letters.push({ reason: letter.reason, error: letter.error, attempts: letter.attempts });
			});
			await Promise.all([worker.ready, dlq.ready]);
			await bus.enqueue(job, { n: 1 });
			await letters.wait();
			expect(letters.items[0]).toEqual({ reason: 'max-attempts', error: 'boom', attempts: 2 });
			await Promise.all([worker.close(), dlq.close()]);
		}, 20_000);

		test('an event reaches every subscribed group once', async () => {
			const event = defineEvent({ type: topic('created'), schema: z.object({ id: z.string() }) });
			const seen = collector<string>(2);
			const billing = bus.subscribe(event, 'billing', (p) => seen.push(`billing:${p.id}`));
			const audit = bus.subscribe(event, 'audit', (p) => seen.push(`audit:${p.id}`));
			await Promise.all([billing.ready, audit.ready]);
			await bus.publish(event, { id: 'o-1' });
			await seen.wait();
			await Bun.sleep(300);
			expect(seen.items.sort()).toEqual(['audit:o-1', 'billing:o-1']);
			await Promise.all([billing.close(), audit.close()]);
		}, 20_000);

		test('a requeued dead event reaches the failed group only', async () => {
			const event = defineEvent({ type: topic('paid'), schema: z.object({ id: z.string() }) });
			const seen = collector<string>(3);
			let billingFailed = false;
			const audit = bus.subscribe(event, 'audit', (p) => seen.push(`audit:${p.id}`));
			const billing = bus.subscribe(
				event,
				'billing',
				(p) => {
					if (!billingFailed) {
						billingFailed = true;
						throw new NonRetryableError('not yet');
					}
					seen.push(`billing:${p.id}`);
				},
				{ backoff: quickBackoff }
			);
			await Promise.all([audit.ready, billing.ready]);
			await bus.publish(event, { id: 'p-1' });
			// The dead letter is in place once a requeue moves it; retry until it has arrived.
			const deadline = Date.now() + 10_000;
			let moved = 0;
			while (moved === 0 && Date.now() < deadline) {
				moved = await bus.deadLetters(event, 'billing').requeue();
			}
			expect(moved).toBe(1);
			seen.push('requeued');
			await seen.wait();
			await Bun.sleep(300);
			expect(seen.items.sort()).toEqual(['audit:p-1', 'billing:p-1', 'requeued']);
			await Promise.all([audit.close(), billing.close()]);
		}, 30_000);

		test('a delayed job is not handled before its time', async () => {
			const job = defineJob({ name: topic('later'), schema: z.object({}) });
			const handled = collector<number>(1);
			const worker = bus.work(job, () => handled.push(Date.now()));
			await worker.ready;
			const sentAt = Date.now();
			await bus.enqueue(job, {}, { delayMs: 1000 });
			await handled.wait();
			expect(handled.items[0]! - sentAt).toBeGreaterThanOrEqual(950);
			await worker.close();
		}, 20_000);
	});
}
