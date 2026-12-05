// The load stand's app: one Node process per run, a producer bus and a worker bus in it, each with
// its own driver over its own clients (the memory driver: two drivers on one server). It measures
// and writes what it saw to $OUT; run.ts judges. Env DRIVER (memory, postgres, rabbitmq, nats,
// redis), PKG (the package name, read from the tarball by run.ts) and PHASE:
//   throughput  MODE=single|batch|fanout: COUNT messages as fast as IN_FLIGHT producers send them,
//               handled by a worker of concurrency CONCURRENCY (fanout: three groups). `batch` builds
//               BATCH messages with bus.prepare and sends them with one driver.publish. Writes
//               throughput-$MODE.json: rates and end-to-end latency (enqueue to handler start).
//   soak        RATE msg/s for MINUTES with planned retries and dead letters; the worker bus (and
//               its driver, not the clients) is closed and recreated halfway. Every SAMPLE_MS: RSS,
//               heap after a forced GC, active resources by type and the broker's connection and
//               consumer counts. Writes soak.json.
// Both end by closing everything and exiting on their own: exit code 3 means something still held
// the event loop 10 s after close, and the line on stderr lists what.

import { writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { connect as connectNats } from '@nats-io/transport-node';
import pg from 'pg';
import { createClient } from 'redis';
import rhea from 'rhea';

const {
	PKG = '',
	DRIVER = '',
	PHASE = '',
	MODE = 'single',
	OUT = '/out',
	COUNT = '20000',
	CONCURRENCY = '20',
	IN_FLIGHT = '32',
	BATCH = '100',
	RATE = '200',
	MINUTES = '10',
	SAMPLE_MS = '5000',
	// Driver options to compare runs with: RabbitMQ `prefetch`, PostgreSQL `notify`.
	PREFETCH,
	PG_NOTIFY = 'true'
} = process.env;

const { createBus, defineEvent, defineJob } = await import(PKG);

const log = (...args) => console.error(new Date().toISOString(), DRIVER, PHASE, ...args);
const errors = [];
const unhandled = [];
process.on('unhandledRejection', (reason) => {
	unhandled.push(String(reason?.stack ?? reason));
	log('unhandled rejection:', reason);
});
const onError = (error, { phase, topic, group } = {}) => {
	errors.push({
		at: Date.now(),
		phase: phase ?? 'driver',
		message: String(error?.message ?? error)
	});
	log(`onError ${phase ?? 'driver'} ${topic ?? ''}/${group ?? ''}:`, error?.message ?? error);
};

// Payloads are produced by this file only; a pass-through Standard Schema keeps zod out.
const schema = { '~standard': { version: 1, vendor: 'stand', validate: (value) => ({ value }) } };
const decoder = new TextDecoder();

/** The clients of one bus, kept for the whole run, and a factory of drivers over them. */
async function clients() {
	const driverModule = await import(`${PKG}/${DRIVER}`);
	switch (DRIVER) {
		case 'memory': {
			// One server for every bus of the process: the memory driver's "broker".
			clients.server ??= driverModule.createMemoryServer();
			return {
				driver: () => driverModule.memory({ server: clients.server }),
				close: async () => {}
			};
		}
		case 'postgres': {
			const pool = new pg.Pool({
				connectionString: 'postgres://broker_kit:broker_kit@postgres:5432/broker_kit',
				max: 10,
				keepAlive: true,
				keepAliveInitialDelayMillis: 10_000,
				query_timeout: 30_000,
				connectionTimeoutMillis: 10_000
			});
			pool.on('error', (error) => onError(error, { phase: 'pool' }));
			return {
				driver: () =>
					driverModule.postgres({ pool, schema: 'load', notify: PG_NOTIFY === 'true', onError }),
				close: () => pool.end(),
				pool
			};
		}
		case 'rabbitmq': {
			// The driver opens and closes its connections itself.
			const connect = () =>
				rhea.connect({
					host: 'rabbitmq',
					port: 5672,
					username: 'broker_kit',
					password: 'broker_kit',
					idle_time_out: 10_000
				});
			return {
				driver: () =>
					driverModule.rabbitmq({
						connect,
						prefix: 'load',
						...(PREFETCH && { prefetch: Number(PREFETCH) })
					}),
				close: async () => {}
			};
		}
		case 'nats': {
			const connection = await connectNats({
				servers: 'nats://nats:4222',
				maxReconnectAttempts: -1,
				pingInterval: 10_000
			});
			return {
				driver: () => driverModule.nats({ connection, prefix: 'load' }),
				close: () => connection.close()
			};
		}
		case 'redis': {
			const client = createClient({
				url: 'redis://redis:6379',
				pingInterval: 5_000,
				socket: {
					socketTimeout: 15_000,
					reconnectStrategy: (retries) => Math.min(2 ** retries * 50, 2_000)
				}
			});
			client.on('error', (error) => onError(error, { phase: 'client' }));
			await client.connect();
			return {
				driver: () => driverModule.redis({ client, prefix: 'load' }),
				close: () => client.close()
			};
		}
		default:
			throw new Error(`unknown DRIVER "${DRIVER}"`);
	}
}

/** A bus over fresh driver: what an app builds at start and again on a config reload. */
const busOver = (set) => {
	const driver = set.driver();
	return {
		driver,
		bus: createBus({ driver, source: 'load-stand', shutdownTimeoutMs: 10_000, onError })
	};
};

/**
 * The broker's own view of connections and consumers, through a connection of its own (excluded
 * from the counts) or the broker's HTTP monitoring. Empty for the memory driver.
 */
async function brokerMonitor() {
	switch (DRIVER) {
		case 'postgres': {
			const client = new pg.Client({
				connectionString: 'postgres://broker_kit:broker_kit@postgres:5432/broker_kit'
			});
			await client.connect();
			// compose.yaml preloads pg_stat_statements: how many queries of each kind the driver runs.
			await client.query('create extension if not exists pg_stat_statements');
			return {
				counters: async () => {
					const { rows } = await client.query(
						`select coalesce(sum(calls) filter (where query ilike '%for update skip locked%'), 0)::int as claim,
							coalesce(sum(calls) filter (where query ilike '%min(visible_at)%'), 0)::int as "nextWake",
							coalesce(sum(calls) filter (where query ilike '%._publish(%'), 0)::int as publish,
							coalesce(sum(calls) filter (where query ilike 'delete from % where seq = $1 and attempt = $2'), 0)::int as ack
						from pg_stat_statements where dbid = (select oid from pg_database where datname = current_database())`
					);
					return rows[0];
				},
				sample: async () => {
					const { rows } = await client.query(
						`select count(*)::int as connections,
							count(*) filter (where query ilike 'listen%')::int as listeners
						from pg_stat_activity
						where datname = current_database() and backend_type = 'client backend'
							and pid <> pg_backend_pid()`
					);
					return rows[0];
				},
				close: () => client.end()
			};
		}
		case 'rabbitmq': {
			const auth = `Basic ${btoa('broker_kit:broker_kit')}`;
			return {
				sample: async () => {
					const response = await fetch('http://rabbitmq:15672/api/overview', {
						headers: { authorization: auth }
					});
					const { connections, channels, consumers } = (await response.json()).object_totals;
					return { connections, channels, consumers };
				},
				close: async () => {}
			};
		}
		case 'nats': {
			const json = async (path) => (await fetch(`http://nats:8222${path}`)).json();
			return {
				sample: async () => {
					const varz = await json('/varz');
					const jsz = await json('/jsz');
					return {
						connections: varz.connections,
						subscriptions: varz.subscriptions,
						consumers: jsz.consumers
					};
				},
				close: async () => {}
			};
		}
		case 'redis': {
			const client = createClient({ url: 'redis://redis:6379' });
			client.on('error', (error) => log('monitor client error:', error.message));
			await client.connect();
			return {
				sample: async () => {
					const list = await client.sendCommand(['CLIENT', 'LIST']);
					let consumers = 0;
					let cursor = '0';
					do {
						const [next, keys] = await client.sendCommand([
							'SCAN',
							cursor,
							'COUNT',
							'1000',
							'TYPE',
							'stream'
						]);
						cursor = String(next);
						for (const key of keys) {
							const groups = await client.sendCommand(['XINFO', 'GROUPS', key]);
							for (const group of groups) {
								// RESP2: a flat [name, value, ...] list per group.
								const fields = Array.isArray(group) ? group : Object.entries(group).flat();
								consumers += Number(fields[fields.indexOf('consumers') + 1]);
							}
						}
					} while (cursor !== '0');
					// Minus this monitoring connection.
					return { connections: String(list).trim().split('\n').length - 1, consumers };
				},
				close: () => client.close()
			};
		}
		default:
			return { sample: async () => ({}), close: async () => {} };
	}
}

function percentiles(values) {
	const sorted = Float64Array.from(values).sort();
	const at = (q) =>
		sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] : NaN;
	return { p50: at(0.5), p95: at(0.95), p99: at(0.99), max: at(1) };
}

const resources = () => {
	const counts = {};
	for (const type of process.getActiveResourcesInfo()) counts[type] = (counts[type] ?? 0) + 1;
	return counts;
};

/** Runs `next` on `width` loops until it returns false. */
const parallel = (width, next) =>
	Promise.all(
		Array.from({ length: width }, async () => {
			while (await next());
		})
	);

async function throughput() {
	const count = Number(COUNT);
	const fanout = MODE === 'fanout';
	const groups = fanout ? ['g1', 'g2', 'g3'] : ['default'];
	const total = count * groups.length;
	const job = defineJob({ name: `load.${MODE}`, schema });
	const event = defineEvent({ type: `load.${MODE}`, schema });
	const producerSet = await clients();
	const workerSet = await clients();
	const producer = busOver(producerSet);
	const worker = busOver(workerSet);

	const latency = new Float64Array(total);
	const seen = new Uint8Array(total);
	let handled = 0;
	let duplicates = 0;
	let lastAt = 0;
	const { promise: all, resolve } = Promise.withResolvers();
	const handler = (g) => (payload) => {
		const slot = g * count + payload.i;
		if (seen[slot]) {
			duplicates++;
			return;
		}
		seen[slot] = 1;
		latency[handled++] = Date.now() - payload.t;
		if (handled === total) {
			lastAt = Date.now();
			resolve();
		}
	};
	const options = { concurrency: Number(CONCURRENCY) };
	const consumers = fanout
		? groups.map((group, g) => worker.bus.subscribe(event, group, handler(g), options))
		: [worker.bus.work(job, handler(0), options)];
	await Promise.all(consumers.map((c) => c.ready));

	const start = Date.now();
	let next = 0;
	if (MODE === 'batch') {
		const size = Number(BATCH);
		// A few batches in flight: each is one driver call, so fewer are needed than single sends.
		await parallel(4, async () => {
			const from = next;
			if (from >= count) return false;
			next = Math.min(count, from + size);
			const messages = await Promise.all(
				Array.from({ length: next - from }, (_, k) =>
					producer.bus.prepare(job, { i: from + k, t: Date.now() })
				)
			);
			await producer.driver.publish(messages);
			return true;
		});
	} else {
		await parallel(Number(IN_FLIGHT), async () => {
			const i = next++;
			if (i >= count) return false;
			const payload = { i, t: Date.now() };
			await (fanout ? producer.bus.publish(event, payload) : producer.bus.enqueue(job, payload));
			return true;
		});
	}
	const publishedAt = Date.now();
	const timer = new AbortController();
	const timeout = sleep(5 * 60_000, 'timeout', { signal: timer.signal }).catch(() => {});
	const outcome = await Promise.race([all.then(() => 'done'), timeout]);
	timer.abort();
	const seconds = (ms) => ms / 1000;
	const result = {
		mode: MODE,
		count,
		deliveries: total,
		handled,
		duplicates,
		complete: outcome === 'done',
		publishPerSec: count / seconds(publishedAt - start),
		handlePerSec:
			outcome === 'done' ? total / seconds(lastAt - start) : handled / seconds(Date.now() - start),
		seconds: seconds((lastAt || Date.now()) - start),
		latencyMs: percentiles(latency.subarray(0, handled)),
		errors,
		unhandled
	};
	await worker.bus.close();
	await producer.bus.close();
	await workerSet.close();
	await producerSet.close();
	writeFileSync(`${OUT}/throughput-${MODE}.json`, JSON.stringify(result));
	log(
		`${handled}/${total} handled, ${result.publishPerSec.toFixed(0)} published/s, ${result.handlePerSec.toFixed(0)} handled/s`
	);
}

/** Planned failures by message number: 10 % fail once, 2 % always (they end as dead letters). */
const failures = (i) => {
	const n = i % 100;
	return n < 10 ? 1 : n < 12 ? Infinity : 0;
};
const MAX_ATTEMPTS = 3;

async function soak() {
	const rate = Number(RATE);
	const durationMs = Number(MINUTES) * 60_000;
	const count = Math.floor((rate * durationMs) / 1000);
	const job = defineJob({ name: 'load.soak', schema });
	const producerSet = await clients();
	const workerSet = await clients();
	const monitor = await brokerMonitor();
	const producer = busOver(producerSet);

	// Preallocated, so the bookkeeping itself does not grow the heap under measurement.
	const sent = new Uint8Array(count);
	const ok = new Uint8Array(count);
	const dead = new Uint8Array(count);
	const attempts = new Uint8Array(count);
	const latency = new Float64Array(count).fill(NaN);
	let handlerRuns = 0;
	let failedEnqueues = 0;

	const startWorker = async () => {
		const set = busOver(workerSet);
		const work = set.bus.work(
			job,
			async ({ i, t }, ctx) => {
				handlerRuns++;
				if (ctx.attempt === 1) latency[i] = Date.now() - t;
				attempts[i] = Math.max(attempts[i], ctx.attempt);
				// A little async work, so deliveries overlap the way real handlers do.
				await sleep(1 + (i % 5));
				if (ctx.attempt <= failures(i)) throw new Error(`planned failure of ${i}`);
				ok[i]++;
			},
			{ concurrency: Number(CONCURRENCY), maxAttempts: MAX_ATTEMPTS, backoff: (n) => n * 500 }
		);
		const letters = set.bus.deadLetters(job).consume((letter) => {
			dead[JSON.parse(decoder.decode(letter.body)).i]++;
		});
		await Promise.all([work.ready, letters.ready]);
		return set;
	};
	let worker = await startWorker();

	const samples = [];
	const start = Date.now();
	let sampling = true;
	const sampler = (async () => {
		while (sampling) {
			const at = Date.now();
			globalThis.gc();
			const { rss, heapTotal, heapUsed, external, arrayBuffers } = process.memoryUsage();
			let broker = {};
			let counters;
			try {
				broker = await monitor.sample();
				counters = await monitor.counters?.();
			} catch (error) {
				log('broker sample failed:', error.message);
			}
			const sample = {
				t: (at - start) / 1000,
				rss,
				heapTotal,
				heapUsed,
				external,
				arrayBuffers,
				handles: resources(),
				broker,
				counters,
				...(producerSet.pool && {
					pool: {
						total: producerSet.pool.totalCount + workerSet.pool.totalCount,
						waiting: producerSet.pool.waitingCount + workerSet.pool.waitingCount
					}
				}),
				handlerRuns,
				errors: errors.length
			};
			samples.push(sample);
			await sleep(Math.max(0, Number(SAMPLE_MS) - (Date.now() - at)));
		}
	})();

	let next = 0;
	/** Sends up to message `until` at the rate, then returns: nothing of the producer is left running. */
	const produce = (until) => {
		const [origin, base] = [Date.now(), next];
		return parallel(8, async () => {
			if (next >= until) return false;
			if (next >= base + ((Date.now() - origin) * rate) / 1000) {
				await sleep(5);
				return true;
			}
			const i = next++;
			for (let tries = 1; ; tries++) {
				try {
					await producer.bus.enqueue(job, { i, t: Date.now() });
					sent[i] = 1;
					return true;
				} catch (error) {
					failedEnqueues++;
					log(`enqueue ${i} failed (try ${tries}):`, error.message);
					if (tries >= 10) return true;
					await sleep(500);
				}
			}
		});
	};

	const finished = (i) => (failures(i) === Infinity ? dead[i] > 0 : ok[i] > 0);
	const unfinished = () => {
		const left = [];
		for (let i = 0; i < next; i++) if (sent[i] && !finished(i)) left.push(i);
		return left;
	};
	let left = [];
	let stats;
	/**
	 * Waits until every sent message finished and the queue is empty, then takes five idle samples
	 * of resources and broker counts. At rest nothing transient is open (no handler, retry or
	 * lease timer), so idle samples before and after the restart compare exactly.
	 */
	const quiet = async () => {
		const from = Date.now();
		left = unfinished();
		while (left.length && Date.now() - from < 120_000) {
			await sleep(250);
			left = unfinished();
		}
		for (let tries = 0; tries < 20; tries++) {
			stats = await worker.bus.stats(job).catch((error) => ({ error: error.message }));
			if (!stats.error && (stats.waiting ?? 0) + (stats.inFlight ?? 0) + (stats.delayed ?? 0) === 0)
				break;
			await sleep(500);
		}
		await sleep(2_000);
		const points = [];
		// A pg pool keeps a connection for 10 s after its last query: one socket, one timer and one
		// broker connection each. How many are left is the app's recent concurrency, not something
		// the bus holds, so they are left out of the counts at rest.
		const pooled = () =>
			producerSet.pool ? producerSet.pool.idleCount + workerSet.pool.idleCount : 0;
		for (let k = 0; k < 5; k++) {
			globalThis.gc();
			const handles = resources();
			for (const type of ['TCPSocketWrap', 'Timeout']) if (handles[type]) handles[type] -= pooled();
			const broker = await monitor.sample().catch(() => ({}));
			if (broker.connections) broker.connections -= pooled();
			points.push({
				t: (Date.now() - start) / 1000,
				handles,
				broker,
				counters: await monitor.counters?.().catch(() => undefined),
				handlerRuns
			});
			await sleep(500);
		}
		return points;
	};

	await produce(Math.floor(count / 2));
	const idleBefore = await quiet();
	const restartAt = Date.now();
	await worker.bus.close();
	worker = await startWorker();
	const restartMs = Date.now() - restartAt;
	log(`worker bus recreated in ${restartMs} ms`);
	await produce(count);
	const producedAt = Date.now();
	const idleAfter = await quiet();
	sampling = false;
	await sampler;

	const ids = (pick) => {
		const list = [];
		for (let i = 0; i < count; i++) if (pick(i)) list.push(i);
		return list;
	};
	const result = {
		rate,
		minutes: Number(MINUTES),
		count,
		sent: ids((i) => sent[i]).length,
		failedEnqueues,
		unfinished: left.slice(0, 20),
		unfinishedCount: left.length,
		deadUnexpected: ids((i) => dead[i] && failures(i) !== Infinity).slice(0, 20),
		deadTwice: ids((i) => dead[i] > 1).length,
		okDuplicates: ids((i) => ok[i] > 1).length,
		attemptsOver: ids((i) => attempts[i] > MAX_ATTEMPTS).length,
		handlerRuns,
		stats,
		restartAt: (restartAt - start) / 1000,
		restartMs,
		producedAt: (producedAt - start) / 1000,
		idleBefore,
		idleAfter,
		latencyMs: percentiles(latency.filter((v) => !Number.isNaN(v))),
		samples,
		errors,
		unhandled
	};
	await worker.bus.close();
	await producer.bus.close();
	await workerSet.close();
	await producerSet.close();
	await monitor.close();
	writeFileSync(`${OUT}/soak.json`, JSON.stringify(result));
	log(`${result.sent} sent, ${left.length} unfinished, ${samples.length} samples`);
}

if (PHASE === 'throughput') await throughput();
else if (PHASE === 'soak') await soak();
else throw new Error('PHASE must be throughput or soak');

// Everything is closed: the process must now exit by itself. Unref'd, so it never keeps it alive.
setTimeout(() => {
	log('still running 10 s after close; active resources:', JSON.stringify(resources()));
	process.exit(3);
}, 10_000).unref();
