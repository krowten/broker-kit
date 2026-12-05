// Runs the conformance suite of the installed broker-kit against one driver, on Node.
// Usage: node suite.mjs <driver> <broker host>. Prints one RESULT line of JSON, then the failures.
// Options mirror the driver test files in the package; cleanup is the broker's own removal.
import { randomUUID } from 'node:crypto';

import { jetstreamManager } from '@nats-io/jetstream';
import { connect as connectNats } from '@nats-io/transport-node';
import { conformanceScenarios } from 'broker-kit/conformance';
import { nats } from 'broker-kit/nats';
import { postgres } from 'broker-kit/postgres';
import { rabbitmq } from 'broker-kit/rabbitmq';
import { redis } from 'broker-kit/redis';
import pg from 'pg';
import { createClient } from 'redis';
import rhea from 'rhea';

const [driverName, host] = process.argv.slice(2);
const id = randomUUID().replaceAll('-', '').slice(0, 8);
const closers = [];

const drivers = {
	postgres: {
		leaseMs: 500,
		async create() {
			const pool = new pg.Pool({
				connectionString: `postgres://broker_kit:broker_kit@${host}:5432/broker_kit`,
				max: 4,
				idleTimeoutMillis: 500
			});
			const driver = postgres({ pool, schema: `bk_${id}`, pollIntervalMs: 200 });
			// Closing the driver ends its pool, like a process exiting.
			return { ...driver, close: async () => (await driver.close(), await pool.end()) };
		}
	},
	rabbitmq: {
		leaseMs: 300,
		create: async () =>
			rabbitmq({
				connect: () =>
					rhea.connect({ host, port: 5672, username: 'broker_kit', password: 'broker_kit' }),
				prefix: `bk${id}`
			})
	},
	nats: {
		async create() {
			const connection = await connectNats({ servers: `nats://${host}:4222` });
			closers.push(async () => {
				const jsm = await jetstreamManager(connection);
				for await (const stream of jsm.streams.list()) await jsm.streams.delete(stream.config.name);
			});
			return nats({ connection, prefix: `bk${id}` });
		}
	},
	redis: {
		leaseMs: 1000,
		async create() {
			const client = createClient({ url: `redis://${host}:6379` });
			client.on('error', () => {});
			await client.connect();
			closers.push(() => client.close());
			return redis({ client, prefix: `bk-${id}`, pollIntervalMs: 200 });
		}
	}
};

const { create, leaseMs } = drivers[driverName];
const timeout = (ms) =>
	new Promise((_, reject) =>
		setTimeout(() => reject(new Error(`timed out after ${ms} ms`)), ms).unref()
	);

const counts = { pass: 0, fail: 0, skip: 0 };
const failures = [];
for (const scenario of await conformanceScenarios({ createDriver: create, leaseMs })) {
	if (scenario.skip) {
		counts.skip++;
		continue;
	}
	try {
		await Promise.race([scenario.run(), timeout(30_000)]);
		counts.pass++;
	} catch (error) {
		counts.fail++;
		failures.push(`${scenario.name}: ${error instanceof Error ? error.message : error}`);
	}
}
for (const close of closers) await close().catch(() => {});
console.log(`RESULT ${JSON.stringify(counts)}`);
for (const line of failures) console.log(`FAILED ${line}`);
process.exit(0);
