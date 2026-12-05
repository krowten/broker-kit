// The load stand: per driver, throughput and latency runs, then a soak at a steady rate with retries,
// dead letters and a worker bus restart halfway, sampled for memory, active resources and the
// broker's connection and consumer counts. Throughput is reported; the soak is asserted: everything
// handled, no heap or handle growth after the warm-up, the broker back to its steady counts after
// the restart, no unhandled rejections or onError storms, and every process exits on its own.
// Run through `bun run stand load`; README.md says what it checks and why.

import { $, file, write } from 'bun';
import { cp, mkdir } from 'node:fs/promises';

const { TARBALL, WORK, DRIVERS, SOAK_MINUTES = '10', PREFETCH, PG_NOTIFY } = process.env;
/** Driver options to compare runs with, passed on to the app when set. */
const tuning = Object.fromEntries(
	Object.entries({ PREFETCH, PG_NOTIFY }).filter(([, value]) => value !== undefined)
) as Record<string, string>;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand load`');

const PROJECT = 'bk-load';
const NETWORK = `${PROJECT}_default`;
const IMAGE = 'node:24-alpine';
const peers = [
	'@opentelemetry/api',
	'pg',
	'rhea',
	'@nats-io/transport-node',
	'@nats-io/jetstream',
	'redis'
];
/** The broker each driver needs; the memory driver needs none and is the baseline. */
const services: Record<string, string | undefined> = {
	memory: undefined,
	postgres: 'postgres',
	rabbitmq: 'rabbitmq',
	nats: 'nats',
	redis: 'redis'
};
const MODES = ['single', 'batch', 'fanout'] as const;

/**
 * Heap growth after the restart, MB per minute of the heap after a forced GC. At 200 msg/s, 1 MB/min
 * is about 85 bytes kept per message: any per-message leak shows above it, while the noise of a
 * settled heap after a full GC stays well below (tens of KB between samples).
 */
const HEAP_SLOPE_MB_PER_MIN = 1;
/** onError calls tolerated over a soak in which nothing is broken; more is a storm. */
const MAX_ERRORS = 5;

const compose = (args: string[]) =>
	$`docker compose -p ${PROJECT} -f ${new URL('compose.yaml', import.meta.url).pathname} ${args}`;
const removeContainers = () =>
	$`docker ps -aq --filter label=${PROJECT}=1 | xargs -r docker rm -f`.nothrow().quiet();
const teardown = async () => {
	await removeContainers();
	await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
};
process.on('SIGINT', () => void teardown().then(() => process.exit(130)));

const user = `${process.getuid?.()}:${process.getgid?.()}`;
const app = `${WORK}/app`;

/** Runs one phase of the app; resolves with its exit code and output. */
async function phase(driver: string, out: string, env: Record<string, string>, name: string) {
	const envArgs = Object.entries({ ...tuning, ...env, DRIVER: driver, PKG: pkg }).flatMap(
		([k, v]) => ['-e', `${k}=${v}`]
	);
	const network = services[driver] ? ['--network', NETWORK] : [];
	const node = ['node', '--expose-gc', '--heapsnapshot-signal=SIGUSR2', '--diagnostic-dir=/out'];
	const { exitCode, stdout, stderr } =
		await $`docker run --rm --name ${`${PROJECT}-${driver}-${name}`} --label ${PROJECT}=1 ${network} --user ${user} -e HOME=/tmp ${envArgs} -v ${app}:/app:ro -v ${out}:/out -w /app ${IMAGE} ${node} load.mjs`
			.nothrow()
			.quiet();
	const output = `${stdout}${stderr}`;
	await write(`${out}/${name}.log`, output);
	return { exitCode, output };
}

type Percentiles = { p50: number; p95: number; p99: number; max: number };
type Throughput = {
	mode: string;
	deliveries: number;
	handled: number;
	duplicates: number;
	complete: boolean;
	publishPerSec: number;
	handlePerSec: number;
	latencyMs: Percentiles;
	errors: unknown[];
	unhandled: string[];
};
type Sample = {
	t: number;
	rss: number;
	heapUsed: number;
	handles: Record<string, number>;
	broker: Record<string, number>;
	/** Query counts by kind (PostgreSQL only), monotonic: reported, not judged. */
	counters?: Record<string, number>;
	handlerRuns: number;
};
type Soak = {
	count: number;
	sent: number;
	failedEnqueues: number;
	unfinished: number[];
	unfinishedCount: number;
	deadUnexpected: number[];
	deadTwice: number;
	okDuplicates: number;
	attemptsOver: number;
	stats: Record<string, number | string>;
	restartAt: number;
	restartMs: number;
	producedAt: number;
	/** Five samples each at rest, before the restart and at the end. */
	idleBefore: Sample[];
	idleAfter: Sample[];
	latencyMs: Percentiles;
	samples: Sample[];
	errors: { phase: string; message: string }[];
	unhandled: string[];
};

const MB = 1024 * 1024;
/** Least-squares slope of y over x. */
function slope(points: [number, number][]) {
	const n = points.length;
	if (n < 3) return NaN;
	const mx = points.reduce((s, [x]) => s + x, 0) / n;
	const my = points.reduce((s, [, y]) => s + y, 0) / n;
	const num = points.reduce((s, [x, y]) => s + (x - mx) * (y - my), 0);
	const den = points.reduce((s, [x]) => s + (x - mx) ** 2, 0);
	return num / den;
}
const max = (values: number[]) => (values.length ? Math.max(...values) : NaN);
const min = (values: number[]) => (values.length ? Math.min(...values) : NaN);

/**
 * The soak's verdict. Windows: `before` from the warm-up to the restart, `after` from the restart
 * plus a settle time to the end, split into its halves `q3` and `q4`.
 * - heap: slope over `after` below HEAP_SLOPE_MB_PER_MIN;
 * - every resource type and broker count: no monotonic growth (the lowest value of `q4` above the
 *   highest of `q3` means it rose and never came back), and at rest after the run no more than at
 *   rest before the restart (the lowest of five idle samples each: the old bus left nothing open).
 */
function judge(soak: Soak) {
	const problems: string[] = [];
	const { samples, restartAt } = soak;
	const end = samples.at(-1)?.t ?? 0;
	const warmup = Math.min(60, restartAt / 2);
	const settle = Math.min(30, (end - restartAt) / 4);
	const before = samples.filter((s) => s.t >= warmup && s.t < restartAt);
	const after = samples.filter((s) => s.t >= restartAt + settle);
	const middle = after.length ? after[0]!.t + (end - after[0]!.t) / 2 : 0;
	const q3 = after.filter((s) => s.t < middle);
	const q4 = after.filter((s) => s.t >= middle);
	const perMin = (pick: (s: Sample) => number) => slope(after.map((s) => [s.t / 60, pick(s) / MB]));
	const heapSlope = perMin((s) => s.heapUsed);
	const rssSlope = perMin((s) => s.rss);
	if (!(heapSlope < HEAP_SLOPE_MB_PER_MIN)) {
		problems.push(`heap grows ${heapSlope.toFixed(2)} MB/min after the restart`);
	}
	const series: Record<string, (s: Sample) => number> = {};
	for (const s of [...samples, ...soak.idleBefore, ...soak.idleAfter]) {
		for (const type of Object.keys(s.handles))
			series[`handle ${type}`] = (x) => x.handles[type] ?? 0;
		for (const key of Object.keys(s.broker)) series[`broker ${key}`] = (x) => x.broker[key] ?? 0;
	}
	const growth: Record<string, string> = {};
	for (const [name, pick] of Object.entries(series)) {
		const [b, c, d] = [before.map(pick), q3.map(pick), q4.map(pick)];
		growth[name] = `${min(b)}..${max(b)} -> ${min(d)}..${max(d)}`;
		if (min(d) > max(c))
			problems.push(`${name} keeps growing: ${max(c)} then ${min(d)}..${max(d)}`);
	}
	// At rest, before the restart and at the end: the same counts, or the old bus left something.
	const rest: Record<string, string> = {};
	for (const [name, pick] of Object.entries(series)) {
		const [b, a] = [soak.idleBefore.map(pick), soak.idleAfter.map(pick)];
		rest[name] = `${min(b)} -> ${min(a)}`;
		if (min(a) > min(b)) {
			problems.push(`${name} at rest: ${min(b)} before the restart, ${min(a)} after`);
		}
	}
	if (soak.sent < soak.count) problems.push(`producer confirmed ${soak.sent}/${soak.count}`);
	if (soak.unfinishedCount) {
		problems.push(
			`${soak.unfinishedCount} sent but never finished (${soak.unfinished.join(', ')})`
		);
	}
	if (soak.deadUnexpected.length) {
		problems.push(`dead letters of jobs that succeed: ${soak.deadUnexpected.join(', ')}`);
	}
	if (soak.deadTwice) problems.push(`${soak.deadTwice} dead-lettered twice`);
	if (soak.attemptsOver) problems.push(`${soak.attemptsOver} ran more than maxAttempts times`);
	const { waiting = 0, inFlight = 0, delayed = 0, error } = soak.stats as Record<string, number>;
	if (error || waiting + inFlight + delayed)
		problems.push(`left over: ${JSON.stringify(soak.stats)}`);
	if (soak.unhandled.length) problems.push(`${soak.unhandled.length} unhandled rejections`);
	if (soak.errors.length > MAX_ERRORS) problems.push(`${soak.errors.length} onError calls`);
	return {
		problems,
		heapSlope,
		rssSlope,
		growth,
		rest,
		queries: queries(soak),
		samples: samples.length
	};
}

/** PostgreSQL: queries of each kind per delivery (handler run) under load, and per second at rest. */
function queries({ samples, idleAfter }: Soak) {
	const [first, busyEnd, idleFrom, idleTo] = [
		samples[0],
		idleAfter[0],
		idleAfter[0],
		idleAfter.at(-1)
	];
	if (!first?.counters || !busyEnd?.counters || !idleTo?.counters) return undefined;
	const runs = busyEnd.handlerRuns - first.handlerRuns;
	const seconds = idleTo.t - idleFrom!.t;
	return Object.fromEntries(
		Object.keys(first.counters).map((kind) => [
			kind,
			{
				perDelivery: +((busyEnd.counters![kind]! - first.counters![kind]!) / runs).toFixed(2),
				idlePerSec: +((idleTo.counters![kind]! - idleFrom!.counters![kind]!) / seconds).toFixed(2)
			}
		])
	);
}

const pkg = (await $`tar -xzOf ${TARBALL} package/package.json`.json()).name as string;
const drivers = DRIVERS?.split(',') ?? Object.keys(services);
const results: Record<string, unknown>[] = [];
const lines: string[] = [];
const startedAt = Date.now();

try {
	for (const driver of drivers) {
		if (!(driver in services)) throw new Error(`no driver "${driver}"`);
	}
	await mkdir(app, { recursive: true });
	await cp(new URL('app', import.meta.url).pathname, app, { recursive: true });
	await write(`${app}/package.json`, JSON.stringify({ private: true, type: 'module' }));
	await $`docker run --rm --user ${user} -e HOME=/tmp -v ${app}:/app -v ${TARBALL}:/stand/package.tgz:ro -w /app ${IMAGE} npm install --no-audit --no-fund --loglevel=error /stand/package.tgz ${peers}`.quiet();

	for (const driver of drivers) {
		const out = `${WORK}/runs/${driver}`;
		await mkdir(out, { recursive: true });
		const service = services[driver];
		if (service) await compose(['up', '-d', '--wait', service]).quiet();
		const problems: string[] = [];
		const throughput: Record<string, Throughput> = {};
		try {
			for (const mode of MODES) {
				const { exitCode, output } = await phase(
					driver,
					out,
					{ PHASE: 'throughput', MODE: mode },
					mode
				);
				if (exitCode !== 0) {
					problems.push(`${mode} exited with ${exitCode}: ${output.trim().split('\n').at(-1)}`);
					continue;
				}
				const result = (await file(`${out}/throughput-${mode}.json`).json()) as Throughput;
				throughput[mode] = result;
				if (!result.complete)
					problems.push(`${mode}: ${result.handled}/${result.deliveries} handled`);
				if (result.unhandled.length)
					problems.push(`${mode}: ${result.unhandled.length} unhandled rejections`);
				if (result.errors.length > MAX_ERRORS)
					problems.push(`${mode}: ${result.errors.length} onError calls`);
				const { latencyMs: l } = result;
				const line = `${driver.padEnd(9)} ${mode.padEnd(7)} ${result.publishPerSec.toFixed(0).padStart(6)} published/s ${result.handlePerSec.toFixed(0).padStart(6)} handled/s  latency p50 ${l.p50} p95 ${l.p95} p99 ${l.p99} ms, ${result.duplicates} duplicates`;
				console.log(line);
			}
			const soakRun = await phase(driver, out, { PHASE: 'soak', MINUTES: SOAK_MINUTES }, 'soak');
			let soak: Soak | undefined;
			let verdict: ReturnType<typeof judge> | undefined;
			if (soakRun.exitCode !== 0) {
				problems.push(
					`soak exited with ${soakRun.exitCode}: ${soakRun.output.trim().split('\n').at(-1)}`
				);
			}
			if (await file(`${out}/soak.json`).exists()) {
				soak = (await file(`${out}/soak.json`).json()) as Soak;
				verdict = judge(soak);
				problems.push(...verdict.problems.map((p) => `soak: ${p}`));
			}
			const result = {
				driver,
				throughput,
				soak: soak && {
					latencyMs: soak.latencyMs,
					restartMs: soak.restartMs,
					sent: soak.sent,
					errors: soak.errors.length,
					heapSlopeMbPerMin: verdict!.heapSlope,
					rssSlopeMbPerMin: verdict!.rssSlope,
					growth: verdict!.growth,
					rest: verdict!.rest,
					queries: verdict!.queries,
					samples: verdict!.samples
				},
				problems
			};
			results.push(result);
			const s = result.soak;
			const line = s
				? `${problems.length ? 'FAIL' : 'PASS'}  ${driver.padEnd(9)} soak ${s.sent} sent, latency p50 ${s.latencyMs.p50} p99 ${s.latencyMs.p99} ms, heap ${s.heapSlopeMbPerMin.toFixed(3)} MB/min, rss ${s.rssSlopeMbPerMin.toFixed(2)} MB/min, restart ${s.restartMs} ms, ${s.errors} onError`
				: `FAIL  ${driver.padEnd(9)} soak did not finish`;
			lines.push(problems.length ? `${line}: ${problems.join('; ')}` : line);
			console.log(lines.at(-1));
			if (s?.queries) console.log(`          queries: ${JSON.stringify(s.queries)}`);
		} finally {
			await removeContainers();
			if (service) await compose(['rm', '-sfv', service]).nothrow().quiet();
		}
	}
} catch (error) {
	lines.push(`FAIL  setup: ${(error as Error).message}`);
	console.log(lines.at(-1));
	if (error instanceof $.ShellError) console.log(error.stderr.toString());
} finally {
	await teardown();
}

/** One Markdown table: throughput per mode, then the soak. */
function markdown() {
	const fmt = (n: number | undefined) => (n === undefined ? '—' : n.toFixed(0));
	const rows = results.map((r) => {
		const t = r.throughput as Record<string, Throughput>;
		const s = r.soak as
			{ latencyMs: Percentiles; heapSlopeMbPerMin: number; rssSlopeMbPerMin: number } | undefined;
		const cell = (mode: string) =>
			t[mode] ? `${fmt(t[mode].publishPerSec)} / ${fmt(t[mode].handlePerSec)}` : '—';
		const lat = (l?: Percentiles) => (l ? `${l.p50} / ${l.p95} / ${l.p99}` : '—');
		const problems = r.problems as string[];
		return `| ${r.driver} | ${cell('single')} | ${lat(t.single?.latencyMs)} | ${cell('batch')} | ${cell('fanout')} | ${lat(s?.latencyMs)} | ${s ? s.heapSlopeMbPerMin.toFixed(3) : '—'} | ${s ? s.rssSlopeMbPerMin.toFixed(2) : '—'} | ${problems.length ? `FAIL: ${problems.join('; ')}` : 'PASS'} |`;
	});
	return [
		`Load stand, ${new Date(startedAt).toISOString()}, soak ${SOAK_MINUTES} min per driver, ${((Date.now() - startedAt) / 60_000).toFixed(1)} min in all.`,
		'',
		'| Driver | Single: published / handled msg/s | Latency p50 / p95 / p99 ms | Batch msg/s | Fan-out ×3 msg/s | Soak latency p50 / p95 / p99 ms | Heap MB/min | RSS MB/min | Soak verdict |',
		'| --- | --- | --- | --- | --- | --- | --- | --- | --- |',
		...rows,
		''
	].join('\n');
}

await write(
	`${WORK}/results.json`,
	JSON.stringify({ startedAt, soakMinutes: Number(SOAK_MINUTES), results }, null, 2)
);
await write(`${WORK}/results.md`, markdown());
console.log(`\n${markdown()}`);
const failed = lines.filter((line) => line.startsWith('FAIL'));
console.log(
	failed.length
		? `load: ${failed.length} of ${lines.length} failed`
		: `load: all ${lines.length} passed`
);
process.exit(failed.length ? 1 : 0);
