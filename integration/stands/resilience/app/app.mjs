// One app, three roles, all on one job of one driver (env DRIVER, JOB):
//   node app.mjs worker    runs bus.work; each handler run appends
//                          `id attempt name ok|fail startMs endMs messageId` to $OUT/handled-$NAME.log,
//                          outside the broker (the name, since every worker is PID 1 in its own
//                          container). With MODE=retries some jobs fail on purpose (see `failures`)
//                          and the worker also reads the dead letters into $OUT/dead-$NAME.log as
//                          `id reason attempts name atMs messageId`. `id` is the job's, the message id is the
//                          broker-kit one: a re-enqueue gets a new one, a driver's copy keeps it.
//   node app.mjs produce   enqueues $COUNT jobs with ids 0..COUNT-1 (or one with id $ID), retrying
//                          a failed enqueue; each confirmed id goes to $OUT/sent.log as `id atMs`, each
//                          failed try to $OUT/failed.log as `id tookMs atMs`. With SCHEDULE_MS set, ids
//                          ending in 9 are enqueued with `at` that far ahead and also go to
//                          $OUT/scheduled.log as `id atMs`
//   node app.mjs stats     prints bus.stats(job) as JSON
//   node app.mjs ballast fill|free
//                          NATS only: fills the server's JetStream storage with a stream of its own
//                          until the server refuses, or deletes that stream
// The stand's run.ts starts these as containers on the brokers' network. The worker also runs on
// Bun and Deno; the code sticks to what all three provide.

import { appendFileSync, writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { jetstream, jetstreamManager } from '@nats-io/jetstream';
import { connect as connectNats } from '@nats-io/transport-node';
import { createBus, defineJob } from 'broker-kit';
import { nats } from 'broker-kit/nats';
import { postgres } from 'broker-kit/postgres';
import { rabbitmq } from 'broker-kit/rabbitmq';
import { redis } from 'broker-kit/redis';
import pg from 'pg';
import { createClient, createCluster } from 'redis';
import rhea from 'rhea';

const {
	DRIVER = '',
	JOB = '',
	OUT = '/out',
	NAME = 'app',
	COUNT = '300',
	PACE_MS = '10',
	LEASE_MS = '5000',
	MODE = 'plain',
	RETRY_MS = '3000',
	MAX_ATTEMPTS = '4',
	SCHEDULE_MS,
	CLIENT_DEFAULTS,
	PROXY,
	ID
} = process.env;
const role = process.argv[2];
const leaseMs = Number(LEASE_MS);
/** With PROXY set, the broker is reached through toxiproxy, which listens on the broker's port. */
const host = (service) => (PROXY ? 'toxiproxy' : service);
/**
 * The client options the driver pages prescribe against a silent partition, so a dead connection
 * is noticed in seconds. CLIENT_DEFAULTS=1 leaves every client at its library defaults instead.
 */
const tuned = (options) => (CLIENT_DEFAULTS ? {} : options);

/** Planned failures of a job in MODE=retries, by id. The same rule is in run.ts. */
const failures = (id) => {
	const n = Number(id) % 10;
	return n <= 2 ? 1 : n <= 4 ? 2 : n === 5 ? Infinity : 0;
};

const log = (...args) => console.error(new Date().toISOString(), NAME, ...args);
// Payloads are produced by this file only; a pass-through Standard Schema keeps zod out.
const job = defineJob({
	name: JOB,
	schema: { '~standard': { version: 1, vendor: 'stand', validate: (value) => ({ value }) } }
});

/** A pg pool; pg emits errors of idle pooled connections on the pool, unhandled they crash the process. */
function pool(server) {
	const created = new pg.Pool({
		connectionString: `postgres://broker_kit:broker_kit@${server}/broker_kit`,
		max: 10,
		...tuned({
			keepAlive: true,
			keepAliveInitialDelayMillis: 10_000,
			query_timeout: 30_000,
			connectionTimeoutMillis: 10_000
		})
	});
	created.on('error', (error) => log('pool error:', error.message));
	return created;
}

/** The driver and a function that closes what the app opened for it. */
async function open() {
	switch (DRIVER) {
		case 'postgres':
		case 'postgres-replica': {
			// The replica column reaches its primary through Toxiproxy's `pg-ha` proxy, which the
			// failover points at the promoted standby: a managed service's endpoint.
			const db = pool(DRIVER === 'postgres' ? `${host('postgres')}:5432` : 'toxiproxy:5433');
			// A long poll interval: consumers have to be woken by NOTIFY, so a LISTEN connection
			// that does not come back after a restart shows up as a stalled worker.
			const driver = postgres({
				pool: db,
				schema: 'resilience',
				notify: true,
				pollIntervalMs: 60_000,
				onError: (error) => log('driver error:', error.message)
			});
			return { driver, close: () => db.end() };
		}
		case 'pgbouncer': {
			// Transaction pooling: LISTEN cannot work, so the driver polls, as its docs prescribe.
			// Toxiproxy's proxy for PgBouncer listens on 6432: 5432 is PostgreSQL's.
			const db = pool(PROXY ? 'toxiproxy:6432' : 'pgbouncer:5432');
			const driver = postgres({
				pool: db,
				schema: 'resilience',
				notify: false,
				pollIntervalMs: 500,
				onError: (error) => log('driver error:', error.message)
			});
			return { driver, close: () => db.end() };
		}
		case 'rabbitmq':
		case 'rabbitmq-cluster': {
			// The cluster column connects to the next node each time the driver reconnects.
			const hosts = DRIVER === 'rabbitmq' ? [host('rabbitmq')] : ['rmq-a', 'rmq-b', 'rmq-c'];
			let next = 0;
			const driver = rabbitmq({
				// rhea drops a connection on which nothing arrived for twice idle_time_out (20 s).
				connect: () =>
					rhea.connect({
						host: hosts[next++ % hosts.length],
						port: 5672,
						username: 'broker_kit',
						password: 'broker_kit',
						...tuned({ idle_time_out: 10_000 })
					}),
				prefix: 'res',
				onError: (error) => log('driver error:', error.message)
			});
			return { driver, close: async () => {} };
		}
		case 'nats': {
			// A long-lived service keeps reconnecting; the client's default gives up after 10 tries,
			// and without waitOnFirstConnect `connect` fails at once when the server is down.
			const connection = await connectNats({
				servers: `nats://${host('nats')}:4222`,
				maxReconnectAttempts: -1,
				waitOnFirstConnect: true,
				...tuned({ pingInterval: 10_000 })
			});
			return {
				driver: nats({
					connection,
					prefix: 'res',
					onError: (error) => log('driver error:', error.message)
				}),
				close: () => connection.close()
			};
		}
		case 'nats-cluster': {
			const connection = await connectNats({
				servers: ['nats-a', 'nats-b', 'nats-c'].map((node) => `nats://${node}:4222`),
				maxReconnectAttempts: -1,
				waitOnFirstConnect: true,
				...tuned({ pingInterval: 10_000 })
			});
			return {
				driver: nats({
					connection,
					prefix: 'res',
					replicas: 3,
					onError: (error) => log('driver error:', error.message)
				}),
				close: () => connection.close()
			};
		}
		case 'redis':
		case 'redis-replica':
		case 'redis-cluster': {
			const options = tuned({
				pingInterval: 5_000,
				socket: {
					socketTimeout: 15_000,
					// The default strategy gives up for good on a socket timeout; keep reconnecting.
					reconnectStrategy: (retries) => Math.min(2 ** retries * 50, 2_000)
				}
			});
			// A producer fails a send at once while disconnected, as the driver page suggests, instead
			// of holding it in node-redis's offline queue for as long as the outage lasts.
			if (role === 'produce') options.disableOfflineQueue = true;
			// The replica column reaches its primary through Toxiproxy's `redis-ha` proxy, which
			// the failover points at the promoted replica: a managed service's endpoint.
			const client =
				DRIVER === 'redis-cluster'
					? createCluster({ rootNodes: [{ url: 'redis://redis-cluster:7001' }], defaults: options })
					: createClient({
							url: DRIVER === 'redis' ? `redis://${host('redis')}:6379` : 'redis://toxiproxy:6380',
							...options
						});
			client.on('error', (error) => log('redis client error:', error.message));
			await client.connect();
			return { driver: redis({ client, prefix: 'res' }), close: () => client.close() };
		}
		default:
			throw new Error(`unknown DRIVER "${DRIVER}"`);
	}
}

if (role === 'ballast') {
	// A stream of its own, filled with 512 KiB messages until the server refuses one: the job's
	// stream then has no room either. `free` deletes it.
	const connection = await connectNats({ servers: 'nats://nats:4222' });
	const manager = await jetstreamManager(connection);
	if (process.argv[3] === 'free') await manager.streams.delete('ballast');
	else {
		await manager.streams.add({ name: 'ballast', subjects: ['ballast'] });
		const js = jetstream(connection);
		const chunk = new Uint8Array(512 * 1024);
		let stored = 0;
		try {
			for (;;) {
				crypto.getRandomValues(chunk.subarray(0, 65_536));
				await js.publish('ballast', chunk);
				stored++;
			}
		} catch (error) {
			log(`ballast: ${stored} × 512 KiB stored, then`, error?.message ?? error);
		}
	}
	await connection.close();
	process.exit(0);
}

const { driver, close } = await open();
const bus = createBus({
	driver,
	source: 'resilience-stand',
	shutdownTimeoutMs: 10_000,
	onError: (error, { phase }) => log(`onError ${phase}:`, error?.message ?? error)
});
const shutdown = async () => {
	await bus.close();
	await close();
};

if (role === 'worker') {
	const retries = MODE === 'retries';
	const options = { concurrency: 5, timeoutMs: 3_000, leaseMs };
	const worker = bus.work(
		job,
		async ({ id }, ctx) => {
			const start = Date.now();
			// Long enough that deliveries are in flight whenever the stand breaks something.
			await sleep(10 + Math.random() * 90);
			const ok = !retries || ctx.attempt > failures(id);
			appendFileSync(
				`${OUT}/handled-${NAME}.log`,
				`${id} ${ctx.attempt} ${NAME} ${ok ? 'ok' : 'fail'} ${start} ${Date.now()} ${ctx.id}\n`
			);
			if (!ok) throw new Error(`planned failure of ${id} at attempt ${ctx.attempt}`);
		},
		retries
			? // No jitter: run.ts checks that no retry came before its delay.
				{ ...options, maxAttempts: Number(MAX_ATTEMPTS), backoff: (n) => Number(RETRY_MS) * n }
			: { ...options, maxAttempts: 50 }
	);
	const readers = [worker.ready];
	if (retries) {
		const decoder = new TextDecoder();
		const dead = bus.deadLetters(job).consume((letter) => {
			const { id } = JSON.parse(decoder.decode(letter.body));
			appendFileSync(
				`${OUT}/dead-${NAME}.log`,
				`${id} ${letter.reason} ${letter.attempts} ${NAME} ${Date.now()} ${letter.id}\n`
			);
		}, options);
		readers.push(dead.ready);
	}
	process.once('SIGTERM', () => {
		log('SIGTERM: closing the bus');
		const begun = Date.now();
		bus
			.close()
			.then(() => {
				// run.ts checks how long bus.close() took during an outage.
				log(`bus closed in ${Date.now() - begun} ms`);
				// The client is the app's; during an outage its own close may wait for the broker.
				return Promise.race([close(), sleep(3_000)]);
			})
			.then(
				() => process.exit(0),
				(error) => {
					log(`close failed after ${Date.now() - begun} ms:`, error);
					process.exit(1);
				}
			);
	});
	await Promise.all(readers);
	writeFileSync(`${OUT}/ready-${NAME}`, '');
	log('ready');
} else if (role === 'produce') {
	const begun = Date.now();
	for (let i = 0; i < Number(COUNT); i++) {
		const id = ID ?? String(i);
		const at = SCHEDULE_MS && id.endsWith('9') ? Date.now() + Number(SCHEDULE_MS) : undefined;
		for (let tries = 1; ; tries++) {
			const tried = Date.now();
			try {
				// A send must fail on its own within 30 s; past 60 s the stand stops waiting, and
				// run.ts counts it as hung. If it lands later, that is a duplicate, not a loss.
				await Promise.race([
					bus.enqueue(job, { id }, at ? { at: new Date(at) } : {}),
					sleep(60_000).then(() => Promise.reject(new Error('enqueue hung for 60 s')))
				]);
				break;
			} catch (error) {
				const took = Date.now() - tried;
				appendFileSync(`${OUT}/failed.log`, `${id} ${took} ${Date.now()}\n`);
				log(`enqueue ${id} failed after ${took} ms (try ${tries}):`, error?.message ?? error);
				// Longer than the longest outage of a scenario.
				if (Date.now() - begun > 240_000) throw error;
				await sleep(500);
			}
		}
		appendFileSync(`${OUT}/sent.log`, `${id} ${Date.now()}\n`);
		if (at) appendFileSync(`${OUT}/scheduled.log`, `${id} ${at}\n`);
		await sleep(Number(PACE_MS));
	}
	await shutdown();
} else if (role === 'stats') {
	console.log(JSON.stringify(await bus.stats(job)));
	await shutdown();
} else {
	throw new Error(`usage: node app.mjs worker|produce|stats|ballast`);
}
