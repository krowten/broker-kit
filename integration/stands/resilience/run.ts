// The resilience stand: workers and a producer run as containers next to real brokers, and the
// stand restarts, pauses, cuts, fills or kills things while they work. Invariant of every scenario:
// within the deadline every enqueued id was handled at least once and nothing is left waiting.
// Duplicates are counted, and bounded by what the workers held. The retry scenarios also check attempt
// numbers, retry delays and dead letters. Checks name the guarantee of
// docs/reference/failure-guarantees.md they hold the library to (G1..G11).
// Run through `bun run stand resilience`; README.md says what it checks and why.

import { $, Glob, file, sleep, write } from 'bun';
import { cp, mkdir, rm } from 'node:fs/promises';

const { TARBALL, WORK, DRIVERS, SCENARIOS, CLIENT_DEFAULTS } = process.env;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand resilience`');

const PROJECT = 'bk-resilience';
const NETWORK = `${PROJECT}_default`;
const COUNT = 300;
/** From the fault to "every id handled and nothing waiting"; a long fault adds its `durationMs`. */
const DEADLINE_MS = 90_000;
/** A job into an idle queue after the scenario must be handled this fast. */
const PROBE_MS = 3_000;
/** Retry scenarios: the delay before retry n is n × RETRY_MS, and the 4th failure dead-letters. */
const RETRY_MS = 3_000;
const MAX_ATTEMPTS = 4;
/** A retry may start this much before its delay is over: timers and two clocks. */
const EARLY_SLACK_MS = 100;
/**
 * NATS writes the times of pending deliveries to disk in whole seconds (`encodeConsumerState` in
 * nats-server), so a retry that waited out its delay through a restart may come this much early.
 */
const NATS_RECOVERY_EARLY_MS = 1_000;
/** A silent partition outlasts the clients' heartbeats: rhea's 2 × idle_time_out, the NATS ping. */
const PARTITION_MS = 90_000;
/** Scheduled jobs (`at`) of the cluster retry scenarios are due this long after enqueue. */
const SCHEDULE_MS = 20_000;
/** A worker's concurrency (app/app.mjs): the most one worker can be handling when a fault hits. */
const CONCURRENCY = 5;
/** The RabbitMQ driver's default prefetch (2 × concurrency): what one worker holds on RabbitMQ. */
const PREFETCH = 2 * CONCURRENCY;
/** G2, G8: a send that cannot succeed fails within 30 s; this allows for the stand's own timers. */
const SEND_FAIL_MS = 35_000;
/** G4: the first job is handled this soon after the fault is over. */
const RECOVERY_MS = 30_000;
/**
 * G6: `bus.close()` returns within `shutdownTimeoutMs` (10 s in app/app.mjs) plus 5 s. Against a
 * frozen broker it takes all of that, so a second for timers on top.
 */
const CLOSE_MS = 16_000;
/** A frozen broker outlasts every client's heartbeat: rhea's 20 s, two NATS pings, Redis's 15 s. */
const FREEZE_MS = 40_000;
/** The clock scenario: the worker's clock behind the brokers', the producer's ahead (libfaketime). */
const CLOCK = { worker: '-30', producer: '+30' };
/** Image of nftables and ss for a worker's network namespace (compose.yaml, service `net`). */
const NET_IMAGE = 'bk-resilience-net';
const NATS_NODES = ['nats-a', 'nats-b', 'nats-c'];
const peers = [
	'@opentelemetry/api',
	'pg',
	'rhea',
	'@nats-io/transport-node',
	'@nats-io/jetstream',
	'redis'
];

const runtimes = {
	node: { image: 'node:24-alpine', command: ['node', 'app.mjs'] },
	bun: { image: 'oven/bun:1.4-alpine', command: ['bun', 'app.mjs'] },
	deno: {
		image: 'denoland/deno:alpine-2.9.8',
		command: ['deno', 'run', '--allow-all', '--node-modules-dir=manual', 'app.mjs']
	},
	/** Node with libfaketime (compose.yaml, service `faketime`); FAKETIME in the env sets the offset. */
	faketime: { image: 'bk-resilience-faketime', command: ['node', 'app.mjs'] }
};
type Runtime = keyof typeof runtimes;

/**
 * The service a fault hits per driver. `pgbouncer` is the PostgreSQL driver behind PgBouncer,
 * `nats-cluster` and `rabbitmq-cluster` the drivers on three nodes, where a fault picks its node (a
 * leader), `redis-replica` and `postgres-replica` the drivers on a primary with a replica behind
 * Toxiproxy, and `redis-cluster` the Redis driver on a three-node Redis Cluster.
 */
const services = {
	postgres: 'postgres',
	rabbitmq: 'rabbitmq',
	nats: 'nats',
	redis: 'redis',
	pgbouncer: 'postgres',
	'nats-cluster': 'nats-a',
	'rabbitmq-cluster': 'rmq-a',
	'redis-replica': 'redis-primary',
	'postgres-replica': 'pg-primary',
	'redis-cluster': 'redis-cluster'
};
type DriverName = keyof typeof services;
const RMQ_NODES = ['rmq-a', 'rmq-b', 'rmq-c'];
const startedServices = {
	...services,
	pgbouncer: ['postgres', 'pgbouncer'],
	'nats-cluster': NATS_NODES,
	'rabbitmq-cluster': RMQ_NODES,
	'redis-replica': ['redis-primary', 'redis-replica', 'toxiproxy'],
	'postgres-replica': ['pg-primary', 'pg-standby', 'toxiproxy']
} satisfies Record<DriverName, string | string[]>;
/** Columns that run only the scenarios that name them in `columns`. */
const ownOnly = new Set<DriverName>([
	'nats-cluster',
	'rabbitmq-cluster',
	'redis-replica',
	'postgres-replica',
	'redis-cluster'
]);
/** Drivers that hand the broker an absolute delivery time from the client's clock (G9). */
const clientClock = new Set<DriverName>(['rabbitmq']);
/** The service a worker connects to, where network faults hit it (and its Toxiproxy proxy). */
const links: Record<DriverName, string> = { ...services, pgbouncer: 'pgbouncer' };

/** Planned failures of a job in the retry scenarios, by id. The same rule is in app/app.mjs. */
const failures = (id: string) => {
	const n = Number(id) % 10;
	return n <= 2 ? 1 : n <= 4 ? 2 : n === 5 ? Infinity : 0;
};

/**
 * What goes wrong mid-stream; `start` starts a fresh worker, `note` adds to the result line. It
 * resolves with the service whose health ends the outage, when that is not `services[driver]`.
 */
type Fault = (ctx: {
	driver: DriverName;
	start: (name: string) => Promise<void>;
	note: (text: string) => void;
	/** A finding of the fault itself, such as a `close()` that took too long. */
	problem: (text: string) => void;
	/**
	 * The broker comes back as it was at this time (replication stopped then): what happened between
	 * it and the end of the fault is undone. Messages confirmed in between may be lost, and ones
	 * finished in between may be handled again; everything before and after is held to G1 and G3.
	 */
	rolledBackTo: (at: number) => void;
	/** The scenario's output directory. */
	out: string;
}) => Promise<string | void>;

type Scenario = {
	workers: string[];
	fault: Fault;
	/** How long the fault itself lasts, when that is long: it moves the deadline. */
	durationMs?: number;
	/** The only columns the scenario runs in; without it, every column but the `ownOnly` ones. */
	columns?: DriverName[];
	/** `postgres-replica`: the primary confirms a commit only once the standby has it on disk. */
	syncStandby?: boolean;
	/** `retries`: some jobs fail on purpose (see `failures`) and the worker reads dead letters. */
	mode?: 'retries';
	/** The producer schedules the ids ending in 9 (`at`, SCHEDULE_MS ahead); none may come early. */
	schedule?: boolean;
	/** Workers reach the broker through toxiproxy; the producer and stats do not. */
	proxy?: boolean;
	/** The producer reaches the broker through toxiproxy; the workers do not. */
	producerProxy?: boolean;
	/** The producer's pause between jobs, ms (default 10): a slow one is still sending at the fault. */
	pace?: number;
	/** The workers' runtime. The producer always runs on Node. */
	runtime?: Runtime;
	/** The broker is stopped before anything starts and started 20 s later, instead of `fault`. */
	downAtStart?: boolean;
	/** Workers and producer run with their clocks off the brokers' by CLOCK. */
	clock?: boolean;
	/**
	 * The fault may lose what the broker had confirmed (a wiped broker, a promoted replica): ids
	 * confirmed before it ended are counted when lost, ids confirmed after must all be handled.
	 */
	mayLose?: boolean;
	/** G5: the fault breaks this process's connection, so its log must show an error after it. */
	breaks?: 'worker' | 'producer';
	/** G8: sends are refused during the fault, so at least one enqueue must fail. */
	refusesSends?: boolean;
};

const compose = (args: string[]) =>
	$`docker compose -p ${PROJECT} -f ${new URL('compose.yaml', import.meta.url).pathname} ${args}`;
const toxiproxy = (args: string[]) =>
	compose(['exec', '-T', 'toxiproxy', '/toxiproxy-cli', ...args]).quiet();

const restart: Fault = async ({ driver }) =>
	void (await compose(['restart', services[driver]]).quiet());

/** Runs a shell script as root in a worker's network namespace, which it shares. */
const inWorkerNet = (worker: string, script: string) =>
	$`docker run --rm --network container:${container(worker)} --cap-add NET_ADMIN ${NET_IMAGE} sh -euc ${script}`.text();
const ipOf = async (service: string) =>
	(
		await $`docker inspect -f ${`{{(index .NetworkSettings.Networks "${NETWORK}").IPAddress}}`} ${PROJECT}-${service}-1`.text()
	).trim();

/** Drops every packet between a container and `ip`, in the container's network namespace. */
const blackhole = (target: string, ip: string) =>
	inWorkerNet(
		target,
		`nft add table inet bk
		nft add chain inet bk out '{ type filter hook output priority 0; }'
		nft add chain inet bk in '{ type filter hook input priority 0; }'
		nft add rule inet bk out ip daddr ${ip} drop
		nft add rule inet bk in ip saddr ${ip} drop`
	);

/**
 * A silent partition between a container (`w1`, or `producer`) and the service it connects to:
 * nothing sends a reset or a FIN and a connection just stops. After `ms` the link comes back.
 * `stale`: only new connections work again, the ones that were open stay black-holed, like a NAT or
 * load balancer that dropped their state; a client that never notices on its own hangs.
 */
const partition =
	(stale: boolean, target = 'w1', ms = PARTITION_MS): Fault =>
	async ({ driver, note, out }) => {
		const ip = await ipOf(links[driver]);
		// The target's sockets to the service with their timers, for the post-mortem.
		const sockets = async (when: string) =>
			write(`${out}/net-${when}.log`, await inWorkerNet(target, `ss -tnoia state all dst ${ip}`));
		await blackhole(target, ip);
		try {
			await sleep(ms);
		} finally {
			await sockets('lift');
			if (!stale) await inWorkerNet(target, 'nft delete table inet bk');
			else {
				// Local ports of the connections that survived the partition: they stay dead.
				const ports = await inWorkerNet(
					target,
					`ports=$(ss -Htn state established dst ${ip} | awk '{ sub(/.*:/, "", $3); print $3 }' | paste -sd, -)
					nft flush chain inet bk out
					nft flush chain inet bk in
					if [ -n "$ports" ]; then
						nft add rule inet bk out ip daddr ${ip} tcp sport "{ $ports }" drop
						nft add rule inet bk in ip saddr ${ip} tcp dport "{ $ports }" drop
					fi
					echo "$ports"`
				);
				const count = ports.trim() ? ports.trim().split(',').length : 0;
				note(`${count} connections still open at the lift, left dead`);
			}
			// Not awaited: the lift is now, and the deadline runs from it.
			void sleep(5_000)
				.then(() => sockets('after'))
				.catch(() => {});
		}
	};

type Jsz = {
	meta_cluster?: { leader?: string };
	account_details?: {
		stream_detail?: {
			name: string;
			cluster?: { leader?: string };
			consumer_detail?: { name: string; cluster?: { leader?: string } }[];
		}[];
	}[];
};
/** JetStream state from the monitoring endpoint of the first node that answers. */
async function jsz(): Promise<Jsz> {
	for (const node of NATS_NODES) {
		const { stdout, exitCode } = await compose([
			'exec',
			'-T',
			node,
			'wget',
			'-qO-',
			'http://localhost:8222/jsz?streams=true&consumers=true'
		])
			.nothrow()
			.quiet();
		if (exitCode === 0) return JSON.parse(stdout.toString()) as Jsz;
	}
	throw new Error('no NATS node answers /jsz');
}

/** The NATS driver's escaping of stream names: `_` to `_u`, `.` to `_p`. */
const streamOf = (job: string) => `res_${job.replaceAll('_', '_u').replaceAll('.', '_p')}`;

/**
 * Kills (SIGKILL) or restarts (SIGTERM) the node that leads the job's stream, the job's consumer or
 * the meta group, waits 5 s and starts it again. A leader change is checked, not assumed: the line
 * says which node it was, what else it led, and who leads the role afterwards.
 */
const leader =
	(role: 'stream' | 'consumer' | 'meta', how: 'kill' | 'restart'): Fault =>
	async ({ note }) => {
		const leaders = (state: Jsz) => {
			const stream = state.account_details
				?.flatMap((a) => a.stream_detail ?? [])
				.find((d) => d.name === streamOf(currentJob));
			return {
				stream: stream?.cluster?.leader,
				consumer: stream?.consumer_detail?.find((c) => c.name !== '_sched')?.cluster?.leader,
				meta: state.meta_cluster?.leader
			};
		};
		const before = leaders(await jsz());
		const node = before[role];
		if (!node || !NATS_NODES.includes(node)) throw new Error(`no ${role} leader in /jsz`);
		const roles = Object.entries(before)
			.filter(([, n]) => n === node)
			.map(([r]) => r);
		const service = `${PROJECT}-${node}-1`;
		if (how === 'kill') await $`docker kill --signal KILL ${service}`.quiet();
		else await $`docker stop --time 20 ${service}`.quiet();
		let after: string | undefined;
		await until(async () => {
			after = leaders(await jsz())[role];
			return !!after && after !== node;
		}, 15_000);
		await sleep(5_000);
		await $`docker start ${service}`.quiet();
		note(`${how} of ${node} (${roles.join(', ')} leader), ${role} leader then ${after ?? 'none'}`);
		return node;
	};

/**
 * The RabbitMQ cluster's counterpart of `leader`: kills (SIGKILL) or restarts (SIGTERM) the node
 * that leads the job's quorum queue, waits 5 s and starts it again.
 */
const queueLeader =
	(how: 'kill' | 'restart'): Fault =>
	async ({ note }) => {
		const leaderNow = async () => {
			for (const node of RMQ_NODES) {
				const { stdout, exitCode } = await compose([
					'exec',
					'-T',
					node,
					'rabbitmqctl',
					'-q',
					'list_queues',
					'name',
					'leader',
					'--formatter',
					'json'
				])
					.nothrow()
					.quiet();
				if (exitCode !== 0) continue;
				const queues = JSON.parse(stdout.toString()) as { name: string; leader: string }[];
				const queue = queues.find((q) => q.name.startsWith(`res.${currentJob}:`));
				return queue?.leader.replace(/^rabbit@/, '');
			}
		};
		const node = await leaderNow();
		if (!node || !RMQ_NODES.includes(node)) throw new Error('no leader of the job queue');
		const service = `${PROJECT}-${node}-1`;
		if (how === 'kill') await $`docker kill --signal KILL ${service}`.quiet();
		else await $`docker stop --time 20 ${service}`.quiet();
		let after: string | undefined;
		await until(async () => {
			after = await leaderNow();
			return !!after && after !== node;
		}, 30_000);
		await sleep(5_000);
		await $`docker start ${service}`.quiet();
		note(`${how} of ${node} (queue leader), leader then ${after ?? 'none'}`);
		return node;
	};

/** The leader scenarios on either cluster column. */
const leaderOf =
	(how: 'kill' | 'restart'): Fault =>
	(ctx) =>
		(ctx.driver === 'rabbitmq-cluster' ? queueLeader(how) : leader('stream', how))(ctx);

const freeze =
	(ms: number): Fault =>
	async ({ driver }) => {
		await compose(['pause', services[driver]]).quiet();
		try {
			await sleep(ms);
		} finally {
			await compose(['unpause', services[driver]]).quiet();
		}
	};

const exec = (service: string, ...command: string[]) =>
	compose(['exec', '-T', service, ...command]).quiet();

/**
 * G8: the broker stops taking writes, then takes them again. RabbitMQ gets a disk alarm (a free
 * disk limit far above the disk) for longer than `publishTimeoutMs`, Redis a `maxmemory` below what
 * it holds (`noeviction`, the default), NATS a ballast stream that fills its storage limit.
 */
const overflow: Fault = async ({ driver, note, out }) => {
	if (!['rabbitmq', 'redis', 'nats'].includes(driver)) throw new Error(`no overflow for ${driver}`);
	// `check_local_alarms` does not see a disk alarm on RabbitMQ 4.4; `check_alarms` does.
	const alarmed = async () =>
		(
			await compose(['exec', '-T', 'rabbitmq', 'rabbitmq-diagnostics', '-q', 'check_alarms'])
				.nothrow()
				.quiet()
		).exitCode !== 0;
	const ballast = (what: string) =>
		run(out, { DRIVER: 'nats', JOB: 'ballast', NAME: 'ballast' }, undefined, [
			'ballast',
			what
		]).quiet();
	let begun = Date.now();
	try {
		if (driver === 'rabbitmq') {
			// Far above any disk this runs on.
			await exec('rabbitmq', 'rabbitmqctl', '-q', 'set_disk_free_limit', '1000000GB');
			if (!(await until(alarmed, 30_000, 500))) throw new Error('no disk alarm after 30 s');
		} else if (driver === 'redis') {
			await exec('redis', 'redis-cli', 'config', 'set', 'maxmemory', '1');
		} else await ballast('fill');
		begun = Date.now();
		await sleep(FREEZE_MS);
	} finally {
		if (driver === 'rabbitmq') {
			await exec('rabbitmq', 'rabbitmqctl', '-q', 'set_disk_free_limit', '50MB');
			await until(async () => !(await alarmed()), 30_000, 500);
		} else if (driver === 'redis') {
			await exec('redis', 'redis-cli', 'config', 'set', 'maxmemory', '0');
		} else await ballast('free');
	}
	note(`writes refused for ${((Date.now() - begun) / 1000).toFixed(0)} s`);
};

/** G11: the broker is replaced by an empty one (container and volumes removed, a new one started). */
const wipe: Fault = async ({ driver }) => {
	await compose(['rm', '-fsv', services[driver]]).quiet();
	await compose(['up', '-d', '--wait', services[driver]]).quiet();
};

/**
 * Points a Toxiproxy proxy at another service and closes the connections it holds. Its API gives up
 * on a request after 5 s and finishes it in the background, which happens while the proxy still
 * dials a killed container: so the outcome is read from the list, not from the command.
 */
const repoint = async (proxy: string, port: number, upstream: string) => {
	const listed = async (text: string) => {
		const { exitCode, stdout } = await toxiproxy(['list']).nothrow();
		return exitCode === 0 ? stdout.toString().includes(text) : undefined;
	};
	await toxiproxy(['delete', proxy]).nothrow();
	const gone = await until(async () => (await listed(proxy)) === false, 30_000);
	await toxiproxy(['create', '-l', `0.0.0.0:${port}`, '-u', upstream, proxy]).nothrow();
	const moved = gone && (await until(async () => (await listed(upstream)) === true, 30_000));
	if (!moved) throw new Error(`the proxy ${proxy} did not move to ${upstream}`);
};

/**
 * G10 on Redis: the primary is killed, the replica promoted, and the `redis-ha` proxy pointed at
 * it, as a managed service moves its endpoint. Replication is asynchronous, so the last writes the
 * primary confirmed may be gone.
 */
const redisFailover: Fault = async ({ note }) => {
	await $`docker kill --signal KILL ${PROJECT}-redis-primary-1`.quiet();
	const offset = (await exec('redis-replica', 'redis-cli', 'info', 'replication').text()).match(
		/slave_repl_offset:(\d+)/
	)?.[1];
	await exec('redis-replica', 'redis-cli', 'replicaof', 'no', 'one');
	await repoint('redis-ha', 6380, 'redis-replica:6379');
	note(`replica promoted at offset ${offset ?? '?'}`);
	return 'redis-replica';
};

const psql = async (service: string, query: string) =>
	(
		await exec(service, 'psql', '-U', 'broker_kit', '-v', 'ON_ERROR_STOP=1', '-Atc', query).text()
	).trim();
const usePrimary = () => repoint('pg-ha', 5433, 'pg-primary:5432');
const useStandby = () => repoint('pg-ha', 5433, 'pg-standby:5432');
/** Every process of the server at once, as a host that loses power; not the container (compose.yaml). */
const killPrimary = async () => {
	const serverUser = ['exec', '-T', '-u', 'postgres', 'pg-primary'];
	await compose([...serverUser, 'sh', '-c', 'kill -KILL -1'])
		.nothrow()
		.quiet();
	const { exitCode } = await exec('pg-primary', 'pg_isready', '-h', '127.0.0.1').nothrow();
	if (exitCode === 0) throw new Error('the primary survived the kill');
};
const stopPrimary = () =>
	compose(['exec', '-T', '-u', 'postgres', 'pg-primary', 'pg_ctl', 'stop', '-m', 'fast']).quiet();
const promote = async () => {
	if ((await psql('pg-standby', 'SELECT pg_promote()')) !== 't')
		throw new Error('the standby was not promoted');
};

/** A primary with an empty database and a standby that follows it, in place of the last scenario's. */
async function freshPair(sync = false) {
	await compose(['rm', '-fsv', 'pg-primary', 'pg-standby']).quiet();
	await compose(['up', '-d', '--wait', 'pg-standby']).quiet();
	await usePrimary();
	// On the running primary, after the standby copied its settings: the promoted standby has no
	// standby of its own to wait for.
	if (sync) {
		await psql('pg-primary', `ALTER SYSTEM SET synchronous_standby_names = '*'`);
		await psql('pg-primary', 'SELECT pg_reload_conf()');
	}
	const following = async () =>
		(await psql('pg-primary', 'SELECT sync_state FROM pg_stat_replication')) ===
		(sync ? 'sync' : 'async');
	if (!(await until(following, 30_000))) throw new Error('the standby does not follow');
}

/** Runs `act` with w1 paused for a second before it, so there is a backlog for it to hit. */
const withBacklog = async (act: () => Promise<unknown>) => {
	const w1 = container('w1');
	await $`docker pause ${w1}`.quiet();
	try {
		await sleep(1_000);
		await act();
	} finally {
		await $`docker unpause ${w1}`.quiet();
	}
};

/**
 * G10 on PostgreSQL, asynchronous: the standby stops receiving, the primary goes on confirming for
 * a few seconds and is killed, the standby is promoted and the endpoint moves to it. What happened
 * in those seconds is undone: sends are lost, and handled messages are back in the queue. w1 has
 * a backlog at each of the two moments: the first to undo, the second to lose.
 */
const pgFailover: Fault = async ({ note, problem, rolledBackTo }) => {
	const alone = async () =>
		(await psql('pg-primary', 'SELECT count(*) FROM pg_stat_replication')) === '0';
	let cut = 0;
	await withBacklog(async () => {
		cut = Date.now();
		await psql('pg-standby', `ALTER SYSTEM SET primary_conninfo = ''`);
		await psql('pg-standby', 'SELECT pg_reload_conf()');
		if (!(await until(alone, 10_000))) problem('the standby went on receiving');
	});
	rolledBackTo(cut);
	await sleep(2_000);
	await withBacklog(killPrimary);
	note(`${((Date.now() - cut) / 1000).toFixed(1)} s of commits not replicated`);
	await promote();
	await useStandby();
	return 'pg-standby';
};

/** The endpoint moves to the standby before it is promoted: for 10 s the server is read-only. */
const pgLatePromotion: Fault = async ({ note, problem }) => {
	await withBacklog(killPrimary);
	await useStandby();
	await sleep(10_000);
	const { stderr } = await $`docker logs ${container('producer')}`.quiet();
	const refused = stderr.toString().match(/read-only transaction/g)?.length ?? 0;
	if (refused) note(`${refused} sends refused as read-only`);
	else problem('no send met the read-only standby');
	await promote();
	return 'pg-standby';
};

/** The primary goes down, by SIGKILL or a clean shutdown, and the standby takes over at once. */
const pgTakeover =
	(how: 'kill' | 'stop'): Fault =>
	async () => {
		await withBacklog(how === 'kill' ? killPrimary : stopPrimary);
		await promote();
		await useStandby();
		return 'pg-standby';
	};

/**
 * G6: `bus.close()` while the broker is frozen or w1 is cut off silently. w1 gets SIGTERM 3 s into
 * the outage and logs how long `bus.close()` took; then the outage ends and w2 takes over.
 */
const closeDuring =
	(outage: 'pause' | 'partition'): Fault =>
	async ({ driver, start, note, problem }) => {
		if (outage === 'pause') await compose(['pause', services[driver]]).quiet();
		// The partition lives in w1's network namespace and ends with it.
		else await blackhole('w1', await ipOf(links[driver]));
		try {
			await sleep(3_000);
			const begun = Date.now();
			await $`docker stop --time 30 ${container('w1')}`.quiet();
			const stopped = Date.now() - begun;
			const { stdout, stderr } = await $`docker logs ${container('w1')}`.nothrow().quiet();
			const logs = `${stdout}${stderr}`;
			const closed = logs.match(/bus closed in (\d+) ms/)?.[1];
			const failed = logs.match(/close failed after (\d+) ms: (.*)/);
			if (failed) problem(`bus.close() failed after ${failed[1]} ms: ${failed[2]}`);
			else if (!closed) problem(`bus.close() did not return; w1 stopped after ${stopped} ms`);
			else if (Number(closed) > CLOSE_MS) problem(`bus.close() took ${closed} ms`);
			else note(`bus.close() in ${closed} ms`);
		} finally {
			if (outage === 'pause') await compose(['unpause', services[driver]]).quiet();
		}
		await start('w2');
	};

const scenarios: Record<string, Scenario> = {
	'broker-restart': { workers: ['w1'], breaks: 'worker', fault: restart },
	'broker-pause': {
		workers: ['w1'],
		columns: ['postgres', 'rabbitmq', 'nats', 'redis', 'pgbouncer', 'redis-cluster'],
		fault: freeze(10_000)
	},
	// Longer than every heartbeat: the clients must notice the dead connection and say so.
	'broker-freeze': {
		workers: ['w1'],
		columns: ['postgres', 'rabbitmq', 'nats', 'redis', 'pgbouncer', 'redis-cluster'],
		durationMs: FREEZE_MS,
		breaks: 'worker',
		fault: freeze(FREEZE_MS)
	},
	'broker-down-start': { workers: ['w1'], downAtStart: true, fault: async () => {} },
	'worker-sigkill': {
		workers: ['w1'],
		fault: async ({ start }) => {
			await $`docker kill --signal KILL ${container('w1')}`.quiet();
			await start('w2');
		}
	},
	'worker-sigterm': {
		workers: ['w1'],
		fault: async ({ start }) => {
			// `docker stop` sends SIGTERM and SIGKILL after 20 s: exit code 0 means bus.close() finished.
			await $`docker stop --time 20 ${container('w1')}`.quiet();
			const code = (
				await $`docker inspect -f {{.State.ExitCode}} ${container('w1')}`.text()
			).trim();
			if (code !== '0') throw new Error(`w1 exited with ${code} after SIGTERM, expected 0`);
			await start('w2');
		}
	},
	'two-workers': { workers: ['w1', 'w2'], fault: async () => {} },
	retries: { workers: ['w1'], mode: 'retries', fault: async () => {} },
	'retries-restart': { workers: ['w1'], mode: 'retries', breaks: 'worker', fault: restart },
	'net-cut': {
		workers: ['w1'],
		proxy: true,
		breaks: 'worker',
		// A disabled proxy closes every open connection and refuses new ones.
		fault: async ({ driver }) => {
			await toxiproxy(['toggle', links[driver]]);
			try {
				await sleep(10_000);
			} finally {
				await toxiproxy(['toggle', links[driver]]);
			}
		}
	},
	'net-latency': {
		workers: ['w1'],
		proxy: true,
		// 1.5 s ± 0.5 s each way for 15 s: longer than half a lease, so lease extensions come late.
		fault: async ({ driver }) => {
			const proxy = links[driver];
			const lag = ['-t', 'latency', '-a', 'latency=1500', '-a', 'jitter=500'];
			await toxiproxy(['toxic', 'add', ...lag, '-n', 'down', proxy]);
			await toxiproxy(['toxic', 'add', ...lag, '-u', '-n', 'up', proxy]);
			try {
				await sleep(15_000);
			} finally {
				await toxiproxy(['toxic', 'remove', '-n', 'down', proxy]);
				await toxiproxy(['toxic', 'remove', '-n', 'up', proxy]);
			}
		}
	},
	'net-partition': {
		workers: ['w1'],
		durationMs: PARTITION_MS,
		breaks: 'worker',
		fault: partition(false)
	},
	'net-stale': {
		workers: ['w1'],
		durationMs: PARTITION_MS,
		breaks: 'worker',
		fault: partition(true)
	},
	'producer-net-cut': {
		workers: ['w1'],
		producerProxy: true,
		pace: 100,
		breaks: 'producer',
		fault: async ({ driver }) => {
			await toxiproxy(['toggle', links[driver]]);
			try {
				await sleep(10_000);
			} finally {
				await toxiproxy(['toggle', links[driver]]);
			}
		}
	},
	'producer-net-partition': {
		workers: ['w1'],
		pace: 100,
		durationMs: 60_000,
		breaks: 'producer',
		fault: partition(false, 'producer', 60_000)
	},
	'close-pause': {
		workers: ['w1'],
		columns: ['postgres', 'rabbitmq', 'nats', 'redis', 'pgbouncer', 'redis-cluster'],
		fault: closeDuring('pause')
	},
	'close-partition': { workers: ['w1'], fault: closeDuring('partition') },
	overflow: {
		workers: ['w1'],
		columns: ['rabbitmq', 'nats', 'redis'],
		pace: 100,
		durationMs: FREEZE_MS,
		refusesSends: true,
		fault: overflow
	},
	'clock-skew': { workers: ['w1'], mode: 'retries', clock: true, fault: async () => {} },
	'broker-wipe': { workers: ['w1'], mayLose: true, breaks: 'worker', fault: wipe },
	'broker-flush': {
		workers: ['w1'],
		columns: ['redis'],
		mayLose: true,
		breaks: 'worker',
		fault: async () => void (await exec('redis', 'redis-cli', 'flushall'))
	},
	failover: {
		workers: ['w1'],
		columns: ['redis-replica'],
		mayLose: true,
		breaks: 'worker',
		fault: redisFailover
	},
	'failover-async': {
		workers: ['w1'],
		columns: ['postgres-replica'],
		// Slow enough that the producer is still sending after the standby took over.
		pace: 50,
		mayLose: true,
		breaks: 'worker',
		fault: pgFailover
	},
	'failover-sync': {
		workers: ['w1'],
		columns: ['postgres-replica'],
		syncStandby: true,
		mode: 'retries',
		schedule: true,
		breaks: 'worker',
		fault: pgTakeover('kill')
	},
	// Nothing may be lost here either: a primary that shuts down cleanly first sends the standby
	// everything it has.
	switchover: {
		workers: ['w1'],
		columns: ['postgres-replica'],
		pace: 50,
		breaks: 'worker',
		fault: pgTakeover('stop')
	},
	'failover-late': {
		workers: ['w1'],
		columns: ['postgres-replica'],
		syncStandby: true,
		pace: 50,
		durationMs: 10_000,
		breaks: 'worker',
		refusesSends: true,
		fault: pgLatePromotion
	},
	'bun-broker-restart': { workers: ['w1'], runtime: 'bun', breaks: 'worker', fault: restart },
	'deno-broker-restart': { workers: ['w1'], runtime: 'deno', breaks: 'worker', fault: restart },
	'pooler-restart': {
		workers: ['w1'],
		columns: ['pgbouncer'],
		breaks: 'worker',
		fault: async () => {
			await compose(['restart', 'pgbouncer']).quiet();
			return 'pgbouncer';
		}
	},
	'leader-kill': {
		workers: ['w1'],
		columns: ['nats-cluster', 'rabbitmq-cluster'],
		fault: leaderOf('kill')
	},
	'leader-restart': {
		workers: ['w1'],
		columns: ['nats-cluster', 'rabbitmq-cluster'],
		fault: leaderOf('restart')
	},
	'meta-leader-kill': { workers: ['w1'], columns: ['nats-cluster'], fault: leader('meta', 'kill') },
	// On RabbitMQ, the leader of the job's quorum queue.
	'retries-stream-kill': {
		workers: ['w1'],
		columns: ['nats-cluster', 'rabbitmq-cluster'],
		mode: 'retries',
		schedule: true,
		fault: leaderOf('kill')
	},
	'retries-consumer-kill': {
		workers: ['w1'],
		columns: ['nats-cluster'],
		mode: 'retries',
		schedule: true,
		fault: leader('consumer', 'kill')
	}
};

/**
 * A scenario with `columns` runs only there. PgBouncer runs the scenarios that break PostgreSQL or
 * the link to PgBouncer, not the runtime ones; the cluster and replica columns only their own.
 */
const applies = (driver: DriverName, s: Scenario) =>
	s.columns
		? s.columns.includes(driver)
		: !ownOnly.has(driver) && (driver !== 'pgbouncer' || !s.runtime);

let current = '';
let currentJob = '';
const container = (worker: string) => `bk-res-${current}-${worker}`;

const user = `${process.getuid?.()}:${process.getgid?.()}`;
const app = `${WORK}/app`;

/** `docker run` on the stand's network with the installed app and a scenario's output dir. */
const run = (
	out: string,
	env: Record<string, string>,
	detach: string | undefined,
	args: string[],
	runtime: Runtime = 'node'
) => {
	const envArgs = Object.entries(env).flatMap(([k, v]) => ['-e', `${k}=${v}`]);
	const mode = detach ? ['-d', '--name', detach, '--label', `${PROJECT}=1`] : ['--rm'];
	const { image, command } = runtimes[runtime];
	return $`docker run ${mode} --network ${NETWORK} --user ${user} -e HOME=/tmp ${envArgs} -v ${app}:/app:ro -v ${out}:/out -w /app ${image} ${command} ${args}`;
};

async function until(check: () => Promise<boolean> | boolean, ms: number, stepMs = 250) {
	const deadline = Date.now() + ms;
	while (Date.now() < deadline) {
		if (await check()) return true;
		await sleep(stepMs);
	}
	return check();
}

async function lines(path: string) {
	const f = file(path);
	return (await f.exists()) ? (await f.text()).split('\n').filter(Boolean) : [];
}

async function linesOf(out: string, pattern: string) {
	const all: string[][] = [];
	for (const path of new Glob(pattern).scanSync({ cwd: out, absolute: true })) {
		for (const line of await lines(path)) all.push(line.split(' '));
	}
	return all;
}

/** One handler run, from `handled-*.log`. */
/** `id` is the job's own, `msg` the message id: a re-enqueue gets a new one, a driver's copy not. */
type Run = { id: string; msg: string; attempt: number; ok: boolean; start: number; end: number };
const runs = async (out: string): Promise<Run[]> =>
	(await linesOf(out, 'handled-*.log')).map(([id, attempt, , result, start, end, msg]) => ({
		id: id!,
		msg: msg!,
		attempt: Number(attempt),
		ok: result === 'ok',
		start: Number(start),
		end: Number(end)
	}));

/** One dead letter, from `dead-*.log`. */
type Dead = { id: string; msg: string; reason: string; attempts: number };
const deadLetters = async (out: string): Promise<Dead[]> =>
	(await linesOf(out, 'dead-*.log')).map(([id, reason, attempts, , , msg]) => ({
		id: id!,
		msg: msg!,
		reason: reason!,
		attempts: Number(attempts)
	}));

const sample = (items: string[]) =>
	`${items.length} (${items.slice(0, 3).join(', ')}${items.length > 3 ? ', ...' : ''})`;

/**
 * The retry contract, from the handler's and the dead-letter reader's logs: per id the attempt
 * never goes back, a job that ended on attempt k was seen at 1..k, no retry came before its delay,
 * and the dead letters are exactly the always-failing jobs, once each, after MAX_ATTEMPTS. All of it
 * is per message id: a job the producer enqueued twice (an enqueue that failed but had landed) is
 * two messages, each with its own attempts and its own dead letter.
 *
 * Two things are allowed only around the outage (`from`..`to`, the fault until the broker is
 * healthy again), and counted in `notes`: a handler run that overlapped it may come back before
 * its delay (its `retry` failed with the connection, so the message returns like a crashed
 * consumer's), and an attempt may be missing before a run that started after the outage began (a
 * delivery lost with the connection before it reached the handler still counts as one).
 * With `recoveryEarlyMs`, a retry whose delay ran through the outage may also come up to that much
 * early, the slack of a broker that keeps its timers in coarser units than a millisecond.
 *
 * A message id that shows one attempt number twice has two copies of the message: a retry or a dead
 * letter that publishes a copy and then settles the original left both when the connection broke
 * in between. The copies retry and dead-letter on their own, so the order, delay and once-only
 * checks of such an id go to `copies`; the caller decides whether its driver documents that.
 */
function checkRetries(
	all: Run[],
	dead: Dead[],
	from: number,
	to: number,
	clockEarly = false,
	recoveryEarlyMs = 0
) {
	const problems: string[] = [];
	const notes: string[] = [];
	const copies: string[] = [];
	const byMsg = Map.groupBy(all, (r) => r.msg);
	const copied = new Set(
		[...byMsg]
			.filter(([, list]) => new Set(list.map((r) => r.attempt)).size < list.length)
			.map(([msg]) => msg)
	);
	const [backwards, gaps, early, lostGaps, lostEarly, skewed, recovered] = [
		[],
		[],
		[],
		[],
		[],
		[],
		[]
	] as string[][];
	for (const [msg, list] of byMsg) {
		list.sort((a, b) => a.start - b.start);
		const { id } = list[0]!;
		for (let i = 1; i < list.length && !copied.has(msg); i++) {
			const [prev, next] = [list[i - 1]!, list[i]!];
			if (next.attempt < prev.attempt)
				backwards.push(`${id}: ${prev.attempt} then ${next.attempt}`);
			const due = prev.end + RETRY_MS * prev.attempt - EARLY_SLACK_MS;
			if (!prev.ok && next.attempt === prev.attempt + 1 && next.start < due) {
				const by = due + EARLY_SLACK_MS - next.start;
				const what = `${id}@${next.attempt} ${by} ms early`;
				const waitedThrough = from > 0 && prev.end < from && next.start >= from;
				(clockEarly
					? skewed
					: prev.end >= from && prev.start <= to
						? lostEarly
						: waitedThrough && by <= recoveryEarlyMs
							? recovered
							: early
				).push(what);
			}
		}
		const okAt = list.filter((r) => r.ok).map((r) => r.attempt);
		const last = okAt.length ? Math.min(...okAt) : Math.max(...list.map((r) => r.attempt));
		for (let a = 1; a <= last; a++) {
			if (list.some((r) => r.attempt === a)) continue;
			const after = list.find((r) => r.attempt > a);
			(after && after.start >= from ? lostGaps : gaps).push(`${id}@${a}`);
		}
	}
	if (backwards.length) problems.push(`attempt went back: ${sample(backwards)}`);
	if (gaps.length) problems.push(`attempts never seen by the handler: ${sample(gaps)}`);
	if (early.length) problems.push(`retried before the delay: ${sample(early)}`);
	// Retries that were waiting out their delay when the fault began: what it had to keep.
	const waiting = [...byMsg.values()].filter((list) =>
		list.some((r, i) => !r.ok && r.end < from && list[i + 1] && list[i + 1]!.start > from)
	).length;
	if (from && waiting) notes.push(`${waiting} retries waiting at the fault`);
	if (lostGaps.length) notes.push(`${lostGaps.length} attempts lost with the connection`);
	if (lostEarly.length) notes.push(`${lostEarly.length} early after a retry during the outage`);
	if (recovered.length) {
		notes.push(
			`${recovered.length} early by under ${recoveryEarlyMs} ms after the broker recovered`
		);
	}
	// G9: the delivery time comes from the worker's clock, which is behind.
	if (skewed.length) notes.push(`${skewed.length} retries early by the worker's clock`);
	if (copied.size)
		copies.push(`two copies of ${sample([...copied].map((m) => byMsg.get(m)![0]!.id))}`);

	const letters = Map.groupBy(dead, (d) => d.msg);
	const unexpected = dead.filter((d) => failures(d.id) !== Infinity).map((d) => d.id);
	const twice = [...letters]
		.filter(([msg, list]) => list.length > (copied.has(msg) ? 2 : 1))
		.map(([, list]) => list[0]!.id);
	const reason = dead.filter((d) => d.reason !== 'max-attempts').map((d) => `${d.id}: ${d.reason}`);
	const soon = dead
		.filter((d) => !(d.attempts >= MAX_ATTEMPTS))
		.map((d) => `${d.id}@${d.attempts}`);
	if (unexpected.length) problems.push(`dead letters of jobs that succeed: ${sample(unexpected)}`);
	if (twice.length) problems.push(`dead-lettered more than once: ${sample(twice)}`);
	if (reason.length) problems.push(`dead-letter reason other than max-attempts: ${sample(reason)}`);
	if (soon.length) problems.push(`dead-lettered before ${MAX_ATTEMPTS} attempts: ${sample(soon)}`);
	return { problems, notes, copies };
}

/**
 * Documented driver behaviour that a scenario may show: the line is KNOWN, not FAIL, when every
 * finding of it is listed here.
 */
const known: Partial<Record<DriverName, string>> = {};

const running = async (name: string) =>
	(await $`docker inspect -f {{.State.Running}} ${name}`.nothrow().quiet().text()).trim() ===
	'true';

const exitCode = async (name: string) =>
	`exit code ${(await $`docker inspect -f {{.State.ExitCode}} ${name}`.nothrow().quiet().text()).trim() || '?'}`;

const removeContainers = () =>
	$`docker ps -aq --filter label=${PROJECT}=1 | xargs -r docker rm -f`.nothrow().quiet();

/** Lines of a container's log (`<ISO time> <name> ...`) written at or after `from`. */
async function logSince(name: string, from: number) {
	const { stdout, stderr } = await $`docker logs ${name}`.nothrow().quiet();
	return `${stdout}${stderr}`.split('\n').filter((line) => Date.parse(line.slice(0, 24)) >= from);
}

/** What reaches the application about a broken connection: an error handler or a failed send. */
const REPORTED = /driver error:|redis client error:|pool error:|onError |enqueue \S+ failed/;

async function scenario(driver: DriverName, name: string): Promise<string> {
	const {
		workers,
		fault,
		mode,
		proxy,
		producerProxy,
		pace,
		runtime,
		schedule,
		downAtStart,
		clock,
		mayLose,
		breaks,
		refusesSends,
		syncStandby,
		durationMs = 0
	} = scenarios[name]!;
	current = `${driver}-${name}`;
	currentJob = `res.${driver}.${name}`;
	const out = `${WORK}/runs/${current}`;
	// A fresh output dir, and a job per driver: `postgres` and `pgbouncer` share one database, so
	// whatever a failed scenario left in the queue must not reach the other column.
	await rm(out, { recursive: true, force: true });
	await mkdir(out, { recursive: true });
	const env = {
		DRIVER: driver,
		JOB: currentJob,
		COUNT: String(COUNT),
		// Every client at its library defaults instead of the options the driver pages prescribe.
		...(CLIENT_DEFAULTS && { CLIENT_DEFAULTS })
	};
	/** libfaketime: the offset moves the wall clock only; timers keep the real monotonic clock. */
	const skew = (offset: string) => ({
		LD_PRELOAD: '/usr/lib/faketime/libfaketimeMT.so.1',
		FAKETIME: offset,
		FAKETIME_DONT_FAKE_MONOTONIC: '1'
	});
	const workerEnv = {
		...env,
		...(mode && { MODE: mode, RETRY_MS: String(RETRY_MS), MAX_ATTEMPTS: String(MAX_ATTEMPTS) }),
		...(proxy && { PROXY: '1' }),
		...(clock && skew(CLOCK.worker))
	};
	const workerRuntime = clock ? 'faketime' : runtime;
	const started: string[] = [];
	const ready = async (worker: string) => {
		if (!(await until(() => file(`${out}/ready-${worker}`).exists(), 60_000))) {
			throw new Error(`${worker} did not get ready in 60 s`);
		}
	};
	const start = async (worker: string, wait = true) => {
		started.push(worker);
		await run(
			out,
			{ ...workerEnv, NAME: worker },
			container(worker),
			['worker'],
			workerRuntime
		).quiet();
		if (wait) await ready(worker);
	};
	const stopped = new Set<string>();
	/** Done means handled for most jobs, dead-lettered for the always-failing ones of `retries`. */
	const finished = (id: string, ok: Set<string>, dead: Set<string>) =>
		mode && failures(id) === Infinity ? dead.has(id) : ok.has(id);
	try {
		if (driver === 'postgres-replica') await freshPair(syncStandby);
		const producerEnv = {
			...env,
			NAME: 'producer',
			...(schedule && { SCHEDULE_MS: String(SCHEDULE_MS) }),
			...(producerProxy && { PROXY: '1' }),
			...(pace && { PACE_MS: String(pace) }),
			...(clock && skew(CLOCK.producer))
		};
		const produce = () =>
			run(
				out,
				producerEnv,
				container('producer'),
				['produce'],
				clock ? 'faketime' : 'node'
			).quiet();
		const faultNotes: string[] = [];
		const faultProblems: string[] = [];
		const note = (text: string) => void faultNotes.push(text);
		const problem = (text: string) => void faultProblems.push(text);
		let undoneFrom = Infinity;
		const rolledBackTo = (at: number) => void (undoneFrom = at);
		let faultAt: number;
		let hit = services[driver];
		if (downAtStart) {
			// G7: everything starts while the broker is down, and must start working once it is up.
			await compose(['stop', services[driver]]).quiet();
			faultAt = Date.now();
			for (const worker of workers) await start(worker, false);
			await produce();
			await sleep(20_000);
			await compose(['start', services[driver]]).quiet();
		} else {
			for (const worker of workers) await start(worker);
			await produce();
			// Break things once a third of the jobs went through: work is in flight on both sides.
			if (!(await until(async () => (await runs(out)).length >= COUNT / 3, 60_000))) {
				throw new Error(`fewer than ${COUNT / 3} jobs handled before the fault`);
			}
			faultAt = Date.now();
			hit = (await fault({ driver, start, note, problem, rolledBackTo, out })) ?? hit;
		}
		const liftedAt = Date.now();
		if (/^(worker|close)-/.test(name)) stopped.add('w1');
		// The outage ends when the broker is healthy again; `restart` returns once it is started.
		// (`compose up --wait` is no use here: it fails on a container unpaused a moment ago.)
		const health = () =>
			$`docker inspect -f {{.State.Health.Status}} ${PROJECT}-${hit}-1`.nothrow().text();
		await until(async () => (await health()).trim() === 'healthy', 60_000, 500);
		const healthyAt = Date.now();
		if (downAtStart) for (const worker of workers) await ready(worker);

		/** Confirmed ids and when; with `mayLose`, the ones confirmed before the fault ended may be gone. */
		const sent = new Map<string, number>();
		const required = (id: string) => {
			const at = sent.get(id)!;
			return !mayLose || at >= liftedAt || (undoneFrom < Infinity && at < undoneFrom);
		};
		const ok = new Set<string>();
		const dead = new Set<string>();
		let stats = '';
		const settled = await until(
			async () => {
				for (const [id, at] of await linesOf(out, 'sent.log')) sent.set(id!, Number(at));
				for (const r of await runs(out)) if (r.ok) ok.add(r.id);
				for (const d of await deadLetters(out)) dead.add(d.id);
				if (sent.size < COUNT) return false;
				for (const id of sent.keys()) if (required(id) && !finished(id, ok, dead)) return false;
				const { stdout, exitCode } = await run(out, { ...env, NAME: 'stats' }, undefined, ['stats'])
					.nothrow()
					.quiet();
				stats = stdout.toString().trim();
				if (exitCode !== 0) return false;
				const { waiting = 0, inFlight = 0, delayed = 0 } = JSON.parse(stats.split('\n').pop()!);
				return waiting + inFlight + delayed === 0;
			},
			DEADLINE_MS + durationMs - (Date.now() - faultAt),
			1000
		);

		const elapsed = ((Date.now() - faultAt) / 1000).toFixed(1);
		const all = await runs(out);
		const handledIds = all.filter((r) => r.ok).map((r) => r.id);
		const duplicates = handledIds.length - new Set(handledIds).size;
		const problems: string[] = [...faultProblems];
		if (settled) {
			// G4: one more job into an idle queue: the workers still consume after the fault, and
			// PostgreSQL's 60 s poll interval means only a working LISTEN picks it up this fast.
			await run(out, { ...env, NAME: 'probe', ID: 'probe', COUNT: '1' }, undefined, [
				'produce'
			]).quiet();
			const probed = async () => (await runs(out)).some((r) => r.id === 'probe' && r.ok);
			if (!(await until(probed, PROBE_MS))) {
				problems.push(`a job enqueued after the fault was not handled within ${PROBE_MS} ms`);
			}
		}
		const missing = [...sent.keys()].filter((id) => required(id) && !finished(id, ok, dead));
		const lost = [...sent.keys()].filter((id) => !required(id) && !finished(id, ok, dead));
		if (sent.size < COUNT) problems.push(`producer confirmed ${sent.size}/${COUNT}`);
		// G1, or G10/G11 for what was confirmed after the fault.
		if (missing.length) problems.push(`${sample(missing)} sent but never finished`);
		if (!settled && !missing.length && sent.size === COUNT) problems.push(`left over: ${stats}`);
		const notes: string[] = [...faultNotes];
		if (mayLose) notes.push(`${lost.length} confirmed before the fault lost`);

		// G2, G8: every failed send failed on its own, and in time.
		const failedSends = (await linesOf(out, 'failed.log')).map(([id, took, at]) => ({
			id: id!,
			took: Number(took),
			at: Number(at)
		}));
		if (failedSends.length) notes.push(`${failedSends.length} enqueues failed`);
		const slow = failedSends
			.filter((f) => f.took > SEND_FAIL_MS)
			.map((f) => `${f.id} after ${f.took} ms`);
		if (slow.length && !CLIENT_DEFAULTS) problems.push(`enqueue failed late: ${sample(slow)}`);
		if (refusesSends && !failedSends.some((f) => f.at >= faultAt)) {
			problems.push('no enqueue failed while the broker refused writes');
		}

		// G3: a message is handled again only if the worker held it when the fault hit. On RabbitMQ
		// that is the whole prefetch: settles sent into a connection that died unnoticed are lost too.
		const perMessage = Map.groupBy(
			all.filter((r) => r.ok),
			(r) => r.msg
		);
		// Successful runs that another one followed; `undone` are the ones the broker had forgotten.
		const repeats = [...perMessage.values()].flatMap((list) =>
			list.toSorted((a, b) => a.end - b.end).slice(0, -1)
		);
		const undone = repeats.filter(
			(first) => first.end >= undoneFrom && first.end < liftedAt
		).length;
		if (undoneFrom < Infinity)
			notes.push(`${undone} handled again after their acknowledgement was undone`);
		if (undoneFrom < Infinity && !(undone && lost.length))
			problems.push('the failover undid nothing, so the scenario showed nothing');
		const again = repeats.length - undone;
		const bound = (driver.startsWith('rabbitmq') ? PREFETCH : CONCURRENCY) * workers.length;
		if (again > bound)
			problems.push(`${again} messages handled twice, more than ${bound} in flight`);

		// G4: work resumes within RECOVERY_MS of the fault's end. Skewed clocks make the handler's
		// times incomparable with the stand's.
		const resumed = all.filter((r) => r.start >= healthyAt).map((r) => r.start);
		if (resumed.length && !clock) {
			const after = Math.min(...resumed) - healthyAt;
			if (after > RECOVERY_MS)
				problems.push(`first job ${(after / 1000).toFixed(1)} s after the fault ended`);
			else if (downAtStart)
				notes.push(`first job ${(after / 1000).toFixed(1)} s after the broker was up`);
		}
		if (durationMs) {
			const after = all.filter((r) => r.start >= liftedAt).map((r) => r.start);
			notes.push(
				after.length
					? `first job ${((Math.min(...after) - liftedAt) / 1000).toFixed(1)} s after the lift`
					: 'no job after the lift'
			);
		}

		// G5: a broken connection reaches the application, from the fault on.
		if (breaks && !CLIENT_DEFAULTS) {
			const who = breaks === 'worker' ? container('w1') : container('producer');
			const reported = (await logSince(who, faultAt)).filter((line) => REPORTED.test(line));
			if (!reported.length) problems.push(`${breaks} reported nothing about the broken connection`);
		}
		if (downAtStart) {
			const errors = (await logSince(container('w1'), faultAt)).filter((l) => REPORTED.test(l));
			notes.push(`${errors.length} errors reported while the broker was down`);
		}

		if (schedule) {
			const due = new Map(
				(await linesOf(out, 'scheduled.log')).map(([id, at]) => [id!, Number(at)])
			);
			const early = all
				.filter((r) => due.has(r.id) && r.start < due.get(r.id)! - EARLY_SLACK_MS)
				.map((r) => `${r.id} ${due.get(r.id)! - r.start} ms early`);
			if (early.length) problems.push(`scheduled job before its time: ${sample(early)}`);
			const pending = [...due.values()].filter((at) => at > faultAt).length;
			notes.push(`${due.size} scheduled, ${pending} due after the fault`);
		}
		const copies: string[] = [];
		if (mode) {
			const checked = clock
				? checkRetries(all, await deadLetters(out), 0, 0, clientClock.has(driver))
				: checkRetries(
						all,
						await deadLetters(out),
						faultAt,
						healthyAt,
						false,
						driver.startsWith('nats') ? NATS_RECOVERY_EARLY_MS : 0
					);
			problems.push(...checked.problems);
			notes.push(...checked.notes);
			copies.push(...checked.copies);
		}
		const reason = known[driver];
		if (copies.length && !reason) problems.push(...copies);
		for (const worker of started) {
			if (!stopped.has(worker) && !(await running(container(worker)))) {
				problems.push(`${worker} is not running (${await exitCode(container(worker))})`);
			}
		}
		const deadDetail = mode ? `, ${dead.size} dead-lettered` : '';
		const noteDetail = notes.length ? ` (${notes.join(', ')})` : '';
		const detail = `${ok.size}/${COUNT} handled${deadDetail}, ${duplicates} duplicates${noteDetail}, ${elapsed} s after the fault`;
		if (problems.length) {
			return `FAIL  ${driver.padEnd(16)} ${name.padEnd(22)} ${detail}: ${problems.join('; ')}`;
		}
		if (copies.length) {
			return `KNOWN ${driver.padEnd(16)} ${name.padEnd(22)} ${detail}: ${copies.join('; ')}: ${reason}`;
		}
		return `PASS  ${driver.padEnd(16)} ${name.padEnd(22)} ${detail}`;
	} catch (error) {
		const stderr = error instanceof $.ShellError ? `: ${error.stderr.toString().trim()}` : '';
		const exited = [];
		for (const worker of started) {
			if (!(await running(container(worker)))) {
				exited.push(`${worker} not running (${await exitCode(container(worker))})`);
			}
		}
		const workers = exited.length ? ` [${exited.join(', ')}]` : '';
		return `FAIL  ${driver.padEnd(16)} ${name.padEnd(22)} ${(error as Error).message}${stderr}${workers}`;
	} finally {
		// Keep each container's output next to its handled log, for a failure's post-mortem.
		for (const worker of [...started, 'producer']) {
			const { stdout, stderr } = await $`docker logs ${container(worker)}`.nothrow().quiet();
			await write(`${out}/${worker}.log`, `${stdout}${stderr}`);
		}
		await removeContainers();
	}
}

const drivers = (DRIVERS?.split(',') ?? Object.keys(services)) as DriverName[];
const names = SCENARIOS?.split(',') ?? Object.keys(scenarios);
const results: string[] = [];

const teardown = async () => {
	await removeContainers();
	await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
};
process.on('SIGINT', () => void teardown().then(() => process.exit(130)));

try {
	await mkdir(app, { recursive: true });
	await cp(new URL('app', import.meta.url).pathname, app, { recursive: true });
	await write(`${app}/package.json`, JSON.stringify({ private: true, type: 'module' }));
	await $`docker run --rm --user ${user} -e HOME=/tmp -v ${app}:/app -v ${TARBALL}:/stand/broker-kit.tgz:ro -w /app ${runtimes.node.image} npm install --no-audit --no-fund --loglevel=error /stand/broker-kit.tgz ${peers}`.quiet();
	const needed = new Set(drivers.flatMap((d) => startedServices[d]));
	const planned = names.filter((n) =>
		drivers.some((d) => scenarios[n] && applies(d, scenarios[n]))
	);
	if (planned.some((n) => scenarios[n]!.proxy || scenarios[n]!.producerProxy))
		needed.add('toxiproxy');
	if (planned.some((n) => /partition|stale/.test(n))) await compose(['build', 'net']).quiet();
	if (planned.some((n) => scenarios[n]!.clock)) await compose(['build', 'faketime']).quiet();
	await compose(['up', '-d', '--wait', ...needed]).quiet();

	for (const driver of drivers) {
		for (const name of names) {
			if (!scenarios[name]) throw new Error(`no scenario "${name}"`);
			if (!applies(driver, scenarios[name])) continue;
			const line = await scenario(driver, name);
			results.push(line);
			console.log(line);
		}
	}
} catch (error) {
	results.push(`FAIL  setup: ${(error as Error).message}`);
	console.log(results.at(-1));
	if (error instanceof $.ShellError) console.log(error.stderr.toString());
} finally {
	await teardown();
}

const failed = results.filter((line) => line.startsWith('FAIL'));
console.log(
	failed.length
		? `resilience: ${failed.length} of ${results.length} failed`
		: `resilience: all ${results.length} passed`
);
process.exit(failed.length ? 1 : 0);
