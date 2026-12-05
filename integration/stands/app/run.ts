// The app stand: a small shop (an HTTP API, an email worker, billing and analytics subscribers),
// each service its own Node container with the OpenTelemetry Node SDK, used the way a team would,
// on every broker in turn. Every scenario asserts its outcome from what the services wrote down,
// the shop's database, the bus's own counters and what the Collector received.
// Run through `bun run stand app`; README.md says what it checks and why.

import { $, Glob, file, sleep, write } from 'bun';
import { cp, mkdir, rm } from 'node:fs/promises';

const { TARBALL, WORK, DRIVERS, SCENARIOS } = process.env;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand app`');

const PROJECT = 'bk-app';
const NETWORK = `${PROJECT}_default`;
const IMAGE = 'node:24-alpine';
/** `shutdownTimeoutMs` of the shop's bus: a SIGTERMed worker must be gone within it. */
const SHUTDOWN_MS = 10_000;
/** At-least-once: a rolling deploy may redeliver a few emails, not more. */
const MAX_DUPLICATES = 5;
/** The guide's schema URL, on every span and metric scope of the library. */
const SCHEMA_URL = 'https://opentelemetry.io/schemas/1.45.0';
// The OpenTelemetry packages are pinned to one release line: they must agree on the API.
const packages = [
	'@opentelemetry/api@1.10.0',
	'@opentelemetry/sdk-node@0.301.2',
	'@opentelemetry/instrumentation@0.301.2',
	'@opentelemetry/instrumentation-http@0.301.2',
	'@opentelemetry/instrumentation-pg@0.78.0',
	'zod@4.6.7',
	'pg',
	'rhea',
	'@nats-io/transport-node',
	'@nats-io/jetstream',
	'redis'
];

/** Per driver: the broker service next to PostgreSQL (the shop's database) and `messaging.system`. */
const drivers = {
	postgres: { broker: [], system: 'postgresql' },
	rabbitmq: { broker: ['rabbitmq'], system: 'rabbitmq' },
	nats: { broker: ['nats'], system: 'nats' },
	redis: { broker: ['redis'], system: 'redis' }
};
type DriverName = keyof typeof drivers;

type Outcome = { detail: string; problems: string[] };
type Scenario = { run: () => Promise<Outcome>; only?: DriverName[] };

const user = `${process.getuid?.()}:${process.getgid?.()}`;
const app = `${WORK}/app`;
const { name: pkg } = JSON.parse(await $`tar -xzOf ${TARBALL} package/package.json`.text());

/** The driver being run and its output directory (mounted at /out in every container). */
let current: DriverName = 'postgres';
let out = `${WORK}/runs/none`;

const compose = (args: string[]) =>
	$`docker compose -p ${PROJECT} -f ${new URL('compose.yaml', import.meta.url).pathname} ${args}`.env(
		{ ...process.env, STAND_USER: user, OTEL_OUT: `${out}/otel` }
	);
const containerOf = (name: string) => `${PROJECT}-${current}-${name}`;
const removeContainers = () =>
	$`docker ps -aq --filter label=${PROJECT}=1 | xargs -r docker rm -f`.nothrow().quiet();

async function until(check: () => Promise<boolean> | boolean, ms: number, stepMs = 250) {
	const deadline = Date.now() + ms;
	while (Date.now() < deadline) {
		if (await check()) return true;
		await sleep(stepMs);
	}
	return check();
}

const sample = (items: string[]) =>
	`${items.length} (${items.slice(0, 3).join(', ')}${items.length > 3 ? ', ...' : ''})`;

async function lines(path: string) {
	const f = file(path);
	return (await f.exists()) ? (await f.text()).split('\n').filter(Boolean) : [];
}

// --- the shop's containers ---------------------------------------------------------------------

const started: string[] = [];
let worker = 'w1';
let generation = 1;
/** The worker's environment; the dead-letter scenario "ships the fix" by adding MAIL_FIXED. */
const workerEnv: Record<string, string> = {};

/** Starts one of the shop's services (`shop.mjs <role>`) under the SDK and waits until it is ready. */
async function startService(name: string, role: string, env: Record<string, string> = {}) {
	const all = {
		PKG: pkg,
		DRIVER: current,
		NAME: name,
		OTEL_SERVICE_NAME: role,
		OTEL_RESOURCE_ATTRIBUTES: `service.instance.id=${name}`,
		OTEL_EXPORTER_OTLP_ENDPOINT: 'http://collector:4318',
		OTEL_EXPORTER_OTLP_PROTOCOL: 'http/protobuf',
		OTEL_TRACES_EXPORTER: 'otlp',
		OTEL_METRICS_EXPORTER: 'otlp',
		OTEL_LOGS_EXPORTER: 'none',
		OTEL_METRIC_EXPORT_INTERVAL: '2000',
		OTEL_BSP_SCHEDULE_DELAY: '500',
		...env
	};
	const envArgs = Object.entries(all).flatMap(([k, v]) => ['-e', `${k}=${v}`]);
	started.push(name);
	await $`docker run -d --name ${containerOf(name)} --label ${PROJECT}=1 --network ${NETWORK} --network-alias ${name} --user ${user} -e HOME=/tmp ${envArgs} -v ${app}:/app:ro -v ${out}:/out -w /app ${IMAGE} node --import ./telemetry.mjs shop.mjs ${role}`.quiet();
	if (!(await until(() => file(`${out}/ready-${name}`).exists(), 60_000))) {
		const logs = await $`docker logs ${containerOf(name)}`.nothrow().quiet();
		throw new Error(`${name} did not get ready in 60 s: ${`${logs.stdout}${logs.stderr}`.trim()}`);
	}
}

/** Starts a new worker generation, then SIGTERMs the old one: a rolling deploy of one replica. */
async function deployWorker() {
	const old = worker;
	const next = `w${++generation}`;
	await startService(next, 'worker', workerEnv);
	const stopAt = Date.now();
	// `docker stop` sends SIGTERM, and SIGKILL only after 30 s: exit code 0 means close() finished.
	await $`docker stop --time 30 ${containerOf(old)}`.quiet();
	const stopMs = Date.now() - stopAt;
	const code = (await $`docker inspect -f {{.State.ExitCode}} ${containerOf(old)}`.text()).trim();
	worker = next;
	const problems: string[] = [];
	if (code !== '0') problems.push(`${old} exited with ${code} after SIGTERM, expected 0`);
	if (stopMs > SHUTDOWN_MS) problems.push(`${old} took ${stopMs} ms to stop, over ${SHUTDOWN_MS}`);
	return { old, next, stopMs, code, problems };
}

/** One HTTP request to the API, from the client container. */
async function api(method: string, path: string, body?: unknown) {
	const args = body === undefined ? [] : [JSON.stringify(body)];
	const text =
		await $`docker exec ${containerOf('client')} node client.mjs ${method} ${path} ${args}`.text();
	return JSON.parse(text) as { status: number; body: any };
}

type Order = { id: string; status: string; jobId: string; eventId: string };
async function ordersOf(prefix: string): Promise<Order[]> {
	return (await lines(`${out}/orders-${prefix}.log`)).map((line) => {
		const [id, status, jobId, eventId] = line.split(' ');
		return { id: id!, status: status!, jobId: jobId!, eventId: eventId! };
	});
}
async function postOrders(prefix: string, count: number, paceMs: number, kind: string) {
	await $`docker exec ${containerOf('client')} node client.mjs orders ${prefix} 1 ${count} ${paceMs} ${kind}`.quiet();
	return ordersOf(prefix);
}
const rejected = (orders: Order[]) =>
	orders.filter((o) => o.status !== '201').map((o) => `${o.id}: ${o.status}`);

/** One handler run, from `<role>-<name>.log`. */
type Run = { order: string; attempt: number; name: string; ok: boolean; msg: string; at: number };
async function runsOf(role: 'worker' | 'billing' | 'analytics'): Promise<Run[]> {
	const all: Run[] = [];
	for (const path of new Glob(`${role}-*.log`).scanSync({ cwd: out, absolute: true })) {
		for (const line of await lines(path)) {
			const [order, attempt, name, result, msg, at] = line.split(' ');
			all.push({
				order: order!,
				attempt: Number(attempt),
				name: name!,
				ok: result === 'ok',
				msg: msg!,
				at: Number(at)
			});
		}
	}
	return all.sort((a, b) => a.at - b.at);
}
const roles = ['worker', 'billing', 'analytics'] as const;
const allRuns = () => Promise.all(roles.map(runsOf));
/** `1ok` or `1fail,2ok`: the attempts one consumer group made for one order, in order. */
const pattern = (runs: Run[], order: string) =>
	runs
		.filter((r) => r.order === order)
		.map((r) => `${r.attempt}${r.ok ? 'ok' : 'fail'}`)
		.join(',');
const numberOf = (id: string) => Number(id.split('-').pop());
/** The planned failures in shop.mjs and client.mjs, as the attempts each group should show. */
const expected = {
	worker: (id: string) => (numberOf(id) % 5 === 1 ? '1fail,2ok' : '1ok'),
	billing: (id: string) => (numberOf(id) % 4 === 0 ? '1fail,2ok' : '1ok'),
	analytics: (id: string) => (numberOf(id) % 3 === 0 ? '1fail,2ok' : '1ok')
};

const pending = (stats: Record<string, number | undefined>) =>
	(stats.waiting ?? 0) + (stats.inFlight ?? 0) + (stats.delayed ?? 0);

/**
 * Waits until every order's email was sent and billing and analytics handled it, and the bus's
 * counters show nothing waiting, in flight or delayed. Resolves with what was left, or undefined.
 */
async function settled(ids: string[], ms = 30_000): Promise<string | undefined> {
	let left = '';
	const done = await until(
		async () => {
			const runs = await allRuns();
			for (const [i, role] of roles.entries()) {
				const ok = new Set(runs[i]!.filter((r) => r.ok).map((r) => r.order));
				const missing = ids.filter((id) => !ok.has(id));
				if (missing.length) {
					left = `${role}: ${sample(missing)} not handled`;
					return false;
				}
			}
			const { body } = await api('GET', '/admin/stats');
			left = `left over: ${JSON.stringify(body)}`;
			return Object.values(body as Record<string, Record<string, number>>).every(
				(s) => pending(s) === 0
			);
		},
		ms,
		500
	);
	return done ? undefined : left;
}

const deadLetterCounts = async () =>
	(await api('GET', '/admin/dead-letters')).body as Record<string, Record<string, number>>;

const psql = async (sql: string) =>
	(
		await compose([
			'exec',
			'-T',
			'postgres',
			'psql',
			'-U',
			'shop',
			'-d',
			'shop',
			'-Atc',
			sql
		]).text()
	).trim();

// --- what the Collector wrote ------------------------------------------------------------------

type AnyValue = {
	stringValue?: string;
	intValue?: string | number;
	doubleValue?: number;
	boolValue?: boolean;
};
type KeyValue = { key: string; value: AnyValue };
const valueOf = (v: AnyValue) =>
	v.stringValue ?? (v.intValue !== undefined ? Number(v.intValue) : (v.doubleValue ?? v.boolValue));
const attributesOf = (list: KeyValue[] = []) =>
	Object.fromEntries(list.map(({ key, value }) => [key, valueOf(value)]));

// OTLP JSON may write enums as numbers or as names.
const KIND = { SERVER: 2, PRODUCER: 4, CONSUMER: 5 };
const kindOf = (kind: number | string) =>
	typeof kind === 'number'
		? kind
		: ['UNSPECIFIED', 'INTERNAL', 'SERVER', 'CLIENT', 'PRODUCER', 'CONSUMER'].indexOf(
				kind.replace('SPAN_KIND_', '')
			);
const STATUS_ERROR = 2;
const statusOf = (code: number | string | undefined) =>
	typeof code === 'string'
		? ['UNSET', 'OK', 'ERROR'].indexOf(code.replace('STATUS_CODE_', ''))
		: code;

/** The Collector's OTLP JSON lines; the last one may be half written while it flushes. */
async function otlpLines(signal: 'traces' | 'metrics'): Promise<any[]> {
	return (await lines(`${out}/otel/${signal}.jsonl`)).flatMap((line) => {
		try {
			return [JSON.parse(line)];
		} catch {
			return [];
		}
	});
}

type Span = {
	service: string;
	scope: string;
	schemaUrl: string | undefined;
	traceId: string;
	spanId: string;
	parentSpanId: string | undefined;
	name: string;
	kind: number;
	status: number | undefined;
	attrs: Record<string, unknown>;
};
async function readSpans(): Promise<Span[]> {
	const spans: Span[] = [];
	for (const batch of await otlpLines('traces')) {
		for (const rs of batch.resourceSpans ?? []) {
			const service = String(attributesOf(rs.resource?.attributes)['service.name']);
			for (const ss of rs.scopeSpans ?? []) {
				for (const s of ss.spans ?? []) {
					spans.push({
						service,
						scope: ss.scope?.name,
						schemaUrl: ss.schemaUrl,
						traceId: s.traceId,
						spanId: s.spanId,
						parentSpanId: s.parentSpanId || undefined,
						name: s.name,
						kind: kindOf(s.kind),
						status: statusOf(s.status?.code),
						attrs: attributesOf(s.attributes)
					});
				}
			}
		}
	}
	return spans;
}

type Metric = {
	service: string;
	scope: string;
	schemaUrl: string | undefined;
	name: string;
	unit: string;
	type: string;
	points: Record<string, unknown>[];
};
async function readMetrics(): Promise<Metric[]> {
	const found: Metric[] = [];
	for (const batch of await otlpLines('metrics')) {
		for (const rm of batch.resourceMetrics ?? []) {
			const service = String(attributesOf(rm.resource?.attributes)['service.name']);
			for (const sm of rm.scopeMetrics ?? []) {
				for (const m of sm.metrics ?? []) {
					const type = ['sum', 'gauge', 'histogram', 'exponentialHistogram'].find((t) => m[t]);
					found.push({
						service,
						scope: sm.scope?.name,
						schemaUrl: sm.schemaUrl,
						name: m.name,
						unit: m.unit,
						type: type ?? '?',
						points: (m[type ?? ''].dataPoints ?? []).map((p: { attributes?: KeyValue[] }) =>
							attributesOf(p.attributes)
						)
					});
				}
			}
		}
	}
	return found;
}

/** The span attributes the OpenTelemetry guide lists, checked on one broker-kit span. */
function checkMessagingSpan(
	span: Span,
	op: 'send' | 'create' | 'process',
	topic: string,
	group?: string
) {
	const problems: string[] = [];
	const want: Record<string, unknown> = {
		'messaging.system': drivers[current].system,
		'messaging.operation.type': op,
		'messaging.operation.name': op,
		'messaging.destination.name': topic,
		...(group && { 'messaging.consumer.group.name': group })
	};
	for (const [key, value] of Object.entries(want)) {
		if (span.attrs[key] !== value) problems.push(`${key}=${span.attrs[key]}, expected ${value}`);
	}
	if (typeof span.attrs['messaging.message.id'] !== 'string')
		problems.push('no messaging.message.id');
	if (!((span.attrs['messaging.message.body.size'] as number) > 0)) {
		problems.push('no messaging.message.body.size');
	}
	const kind = op === 'process' ? KIND.CONSUMER : KIND.PRODUCER;
	if (span.kind !== kind) problems.push(`kind ${span.kind}, expected ${kind}`);
	if (span.schemaUrl !== SCHEMA_URL) problems.push(`schema URL ${span.schemaUrl}`);
	return problems.map((p) => `${span.service} "${span.name}": ${p}`);
}

// --- scenarios ---------------------------------------------------------------------------------

const scenarios: Record<string, Scenario> = {
	/** Orders over HTTP: each email sent once, an invoice per order, analytics saw every event. */
	'happy-path': {
		async run() {
			const N = 20;
			const orders = await postOrders('happy', N, 20, 'mixed');
			const problems = rejected(orders);
			const ids = orders.map((o) => o.id);
			const left = await settled(ids);
			if (left) problems.push(left);
			const runs = await allRuns();
			// Retries are per group: each group's attempts follow only its own planned failures.
			for (const [i, role] of roles.entries()) {
				const wrong = ids
					.filter((id) => pattern(runs[i]!, id) !== expected[role](id))
					.map((id) => `${id} ${pattern(runs[i]!, id) || 'none'}`);
				if (wrong.length) problems.push(`${role} attempts not as planned: ${sample(wrong)}`);
			}
			const invoices = await psql(`SELECT count(*) FROM invoices WHERE order_id LIKE 'happy-%'`);
			if (invoices !== String(N)) problems.push(`${invoices} invoices for ${N} orders`);
			const retries = roles.map((role, i) => `${runs[i]!.filter((r) => !r.ok).length} ${role}`);
			return { detail: `${N} orders, retries: ${retries.join(', ')}`, problems };
		}
	},

	/** HTTP request, producer spans and every consumer's process spans in one trace; the metrics. */
	'one-trace': {
		async run() {
			// trace-1 has a flaky address: its email is sent on the second attempt, in the same trace.
			const orders = await postOrders('trace', 3, 0, 'mixed');
			const problems = rejected(orders);
			const left = await settled(orders.map((o) => o.id));
			if (left) problems.push(left);
			const runs = await allRuns();
			const producer = current === 'postgres' ? 'create' : 'send';
			const job = 'order.confirmation-email';
			const event = 'order.placed';
			let spans: Span[] = [];
			const find = (service: string, name: string, id: string) =>
				spans.filter(
					(s) => s.service === service && s.name === name && s.attrs['messaging.message.id'] === id
				);
			// Every handler run of these orders has its process span, once the exporters flushed.
			const consumers = (o: Order) => [
				{ role: 'worker', name: `process ${job}`, id: o.jobId, runs: runs[0]!, group: 'default' },
				{
					role: 'billing',
					name: `process ${event}`,
					id: o.eventId,
					runs: runs[1]!,
					group: 'billing'
				},
				{
					role: 'analytics',
					name: `process ${event}`,
					id: o.eventId,
					runs: runs[2]!,
					group: 'analytics'
				}
			];
			const complete = () =>
				orders.every(
					(o) =>
						find('api', `${producer} ${job}`, o.jobId).length === 1 &&
						find('api', `${producer} ${event}`, o.eventId).length === 1 &&
						consumers(o).every(
							(c) =>
								find(c.role, c.name, c.id).length === c.runs.filter((r) => r.order === o.id).length
						)
				);
			await until(
				async () => {
					spans = await readSpans();
					return complete();
				},
				20_000,
				500
			);
			if (!complete()) problems.push('not every span reached the Collector in 20 s');

			let pgSpans = 0;
			for (const o of orders) {
				const [jobSpan] = find('api', `${producer} ${job}`, o.jobId);
				const [eventSpan] = find('api', `${producer} ${event}`, o.eventId);
				if (!jobSpan || !eventSpan) {
					problems.push(`${o.id}: no ${producer} spans`);
					continue;
				}
				problems.push(...checkMessagingSpan(jobSpan, producer, job));
				problems.push(...checkMessagingSpan(eventSpan, producer, event));
				// The HTTP server span of POST /orders is the parent of both producer spans.
				const server = spans.find((s) => s.spanId === jobSpan.parentSpanId);
				const path = server?.attrs['url.path'] ?? server?.attrs['http.target'];
				const method = server?.attrs['http.request.method'] ?? server?.attrs['http.method'];
				if (
					server?.service !== 'api' ||
					server.kind !== KIND.SERVER ||
					path !== '/orders' ||
					method !== 'POST'
				) {
					problems.push(
						`${o.id}: the parent of "${jobSpan.name}" is not the POST /orders server span`
					);
					continue;
				}
				if (eventSpan.parentSpanId !== server.spanId) {
					problems.push(`${o.id}: "${eventSpan.name}" is not a child of the server span`);
				}
				const trace = server.traceId;
				const inTrace = spans.filter((s) => s.traceId === trace);
				if (jobSpan.traceId !== trace || eventSpan.traceId !== trace) {
					problems.push(`${o.id}: producer spans in another trace`);
				}
				// pg is instrumented: the order's insert (and, on PostgreSQL, publishIn) is in the trace.
				const pgInApi = inTrace.filter(
					(s) => s.service === 'api' && s.scope === '@opentelemetry/instrumentation-pg'
				);
				if (!pgInApi.length) problems.push(`${o.id}: no pg span of the api in the trace`);
				pgSpans += pgInApi.length;
				for (const c of consumers(o)) {
					const parent = c.role === 'worker' ? jobSpan : eventSpan;
					const processSpans = find(c.role, c.name, c.id);
					for (const span of processSpans) {
						problems.push(...checkMessagingSpan(span, 'process', c.name.slice(8), c.group));
						if (span.traceId !== trace || span.parentSpanId !== parent.spanId) {
							problems.push(`${o.id}: ${c.role} "${span.name}" not a child of "${parent.name}"`);
						}
					}
					// A failed attempt: a separate process span with status ERROR and error.type.
					const failed = c.runs.filter((r) => r.order === o.id && !r.ok).length;
					const errors = processSpans.filter(
						(s) => s.status === STATUS_ERROR && s.attrs['error.type'] === 'Error'
					).length;
					if (errors !== failed) {
						problems.push(`${o.id}: ${c.role} failed ${failed}×, ${errors} ERROR spans`);
					}
				}
				// A span started in a handler is a child of process: billing's invoice insert.
				const billingProcess = new Set(
					find('billing', `process ${event}`, o.eventId).map((s) => s.spanId)
				);
				const insert = spans.some(
					(s) =>
						s.service === 'billing' &&
						s.scope === '@opentelemetry/instrumentation-pg' &&
						billingProcess.has(s.parentSpanId ?? '')
				);
				if (!insert) problems.push(`${o.id}: billing's pg span is not a child of its process span`);
			}

			// The guide's metrics, with its units, from the services that produce them.
			const want = [
				...(producer === 'send'
					? [
							{
								service: 'api',
								name: 'messaging.client.sent.messages',
								unit: '{message}',
								type: 'sum'
							}
						]
					: []),
				...roles.flatMap((service) => [
					{ service, name: 'messaging.client.consumed.messages', unit: '{message}', type: 'sum' },
					{ service, name: 'messaging.process.duration', unit: 's', type: 'histogram' }
				])
			];
			let metrics: Metric[] = [];
			const metricOf = (w: (typeof want)[number]) =>
				metrics.find(
					(m) => m.service === w.service && m.scope === 'broker-kit' && m.name === w.name
				);
			await until(
				async () => {
					metrics = await readMetrics();
					return want.every(metricOf);
				},
				15_000,
				500
			);
			for (const w of want) {
				const m = metricOf(w);
				if (!m) {
					problems.push(`${w.service}: no metric ${w.name}`);
					continue;
				}
				if (m.unit !== w.unit || m.type !== w.type) {
					problems.push(
						`${w.service} ${w.name}: ${m.type} in "${m.unit}", expected ${w.type} in "${w.unit}"`
					);
				}
				if (m.schemaUrl !== SCHEMA_URL)
					problems.push(`${w.service} ${w.name}: schema URL ${m.schemaUrl}`);
				for (const point of m.points) {
					const keys = [
						'messaging.system',
						'messaging.operation.type',
						'messaging.destination.name',
						...(w.service === 'api' ? [] : ['messaging.consumer.group.name'])
					];
					const missing = keys.filter((k) => point[k] === undefined);
					const extra = ['messaging.message.id', 'messaging.message.body.size'].filter(
						(k) => point[k] !== undefined
					);
					if (missing.length || extra.length) {
						problems.push(
							`${w.service} ${w.name}: a point ${missing.length ? `without ${missing}` : ''}${extra.length ? ` with ${extra}` : ''}`
						);
						break;
					}
				}
			}
			const workerDuration = metrics.find(
				(m) => m.service === 'worker' && m.name === 'messaging.process.duration'
			);
			if (workerDuration && !workerDuration.points.some((p) => p['error.type'] === 'Error')) {
				problems.push(
					'worker messaging.process.duration: no point with error.type after a failure'
				);
			}
			const unsent =
				producer === 'create'
					? ', no sent.messages: prepare + publishIn sends nothing through the bus'
					: '';
			return {
				detail: `${orders.length} orders, ${spans.length} spans (${pgSpans} pg in the api traces), ${want.length} metrics${unsent}`,
				problems
			};
		}
	},

	/** Mail that always bounces: dead letters, the fix ships, the admin requeues, the mail goes out. */
	'dead-letters': {
		async run() {
			const K = 3;
			const orders = await postOrders('bounce', K, 0, 'bounce');
			const problems = rejected(orders);
			const ids = orders.map((o) => o.id);
			const byJob = new Map(orders.map((o) => [o.jobId, o]));
			const dead = await until(
				async () => (await deadLetterCounts()).email?.waiting === K,
				30_000,
				500
			);
			if (!dead) problems.push(`dead letters: ${JSON.stringify(await deadLetterCounts())}`);
			const mail = await runsOf('worker');
			const wrong = ids.filter((id) => pattern(mail, id) !== '1fail,2fail,3fail');
			if (wrong.length)
				problems.push(
					`attempts before the dead letter: ${sample(wrong.map((id) => `${id} ${pattern(mail, id)}`))}`
				);

			// The fix ships as a new worker generation, then the admin sends the letters back.
			workerEnv.MAIL_FIXED = '1';
			const deploy = await deployWorker();
			problems.push(...deploy.problems);
			const { status, body } = await api('POST', '/admin/requeue', { queue: 'email' });
			if (status !== 200 || body.moved !== K)
				problems.push(`requeue: ${status} ${JSON.stringify(body)}`);
			const letters: any[] = body.letters ?? [];
			const reported = letters.map((l) => {
				const order = byJob.get(l.ceId);
				const ok =
					order &&
					JSON.parse(l.body).orderId === order.id &&
					l.reason === 'max-attempts' &&
					l.attempts === 3 &&
					l.error === 'Mailbox does not exist' &&
					l.group === 'default';
				return ok ? undefined : JSON.stringify(l);
			});
			if (letters.length !== K || reported.some(Boolean)) {
				problems.push(`onLetter saw ${letters.length}: ${reported.filter(Boolean).join(' ')}`);
			}
			const left = await settled(ids);
			if (left) problems.push(left);
			// Requeued as new messages: attempt 1 again, on the fixed worker, under a new id.
			const after = (await runsOf('worker')).filter((r) => ids.includes(r.order) && r.ok);
			const odd = after.filter((r) => r.attempt !== 1 || r.name !== worker || byJob.has(r.msg));
			if (after.length !== K || odd.length) {
				problems.push(
					`after requeue: ${after.map((r) => `${r.order}@${r.attempt} ${r.name}`).join(', ')}`
				);
			}
			const counts = await deadLetterCounts();
			if (counts.email?.waiting !== 0)
				problems.push(`dead letters left: ${JSON.stringify(counts)}`);
			return {
				detail: `${K} dead-lettered after 3 attempts, ${body.moved} requeued and sent by ${worker}`,
				problems
			};
		}
	},

	/** A new worker starts while orders come in, then the old one gets SIGTERM. */
	'rolling-deploy': {
		async run() {
			const COUNT = 200;
			await $`docker exec -d ${containerOf('client')} node client.mjs orders roll 1 ${COUNT} 25 mixed`.quiet();
			await until(async () => (await ordersOf('roll')).length >= 40, 30_000);
			const deploy = await deployWorker();
			const problems = [...deploy.problems];
			if (await file(`${out}/done-roll`).exists()) {
				problems.push(
					'the orders stopped before the old worker did: nothing was deployed under load'
				);
			}
			await until(() => file(`${out}/done-roll`).exists(), 60_000);
			const orders = await ordersOf('roll');
			problems.push(...rejected(orders));
			if (orders.length !== COUNT) problems.push(`${orders.length}/${COUNT} orders placed`);
			const ids = orders.map((o) => o.id);
			const left = await settled(ids, 60_000);
			if (left) problems.push(left);
			const sent = (await runsOf('worker')).filter((r) => r.ok && r.order.startsWith('roll-'));
			const perOrder = Map.groupBy(sent, (r) => r.order);
			const lost = ids.filter((id) => !perOrder.has(id));
			const duplicates = sent.length - perOrder.size;
			if (lost.length) problems.push(`emails never sent: ${sample(lost)}`);
			if (duplicates > MAX_DUPLICATES)
				problems.push(`${duplicates} duplicate emails, at most ${MAX_DUPLICATES}`);
			const byOld = sent.filter((r) => r.name === deploy.old).length;
			const byNew = sent.filter((r) => r.name === deploy.next).length;
			if (!byOld || !byNew)
				problems.push(`${deploy.old} sent ${byOld}, ${deploy.next} sent ${byNew}`);
			return {
				detail: `${COUNT} orders, ${deploy.old} sent ${byOld}, ${deploy.next} ${byNew}, ${duplicates} duplicates, ${deploy.old} exited ${deploy.code} in ${deploy.stopMs} ms`,
				problems
			};
		}
	},

	/** PostgreSQL: a repeated order id fails its insert after publishIn; the rollback takes both messages. */
	transaction: {
		only: ['postgres'],
		async run() {
			const first = await api('POST', '/orders', {
				id: 'tx-1',
				email: 'customer1@shop.test',
				total: 12
			});
			const problems = first.status === 201 ? [] : [`first order: ${first.status}`];
			const left = await settled(['tx-1']);
			if (left) problems.push(left);
			const again = await api('POST', '/orders', {
				id: 'tx-1',
				email: 'customer2@shop.test',
				total: 99
			});
			if (again.status !== 409)
				problems.push(`the repeated order got ${again.status}, expected 409`);
			// A message that escaped the rollback would be claimed at once (NOTIFY) or within a poll.
			await sleep(3_000);
			const runs = await allRuns();
			for (const [i, role] of roles.entries()) {
				const own = role === 'worker' ? first.body.jobId : first.body.eventId;
				const mine = runs[i]!.filter((r) => r.order === 'tx-1');
				if (mine.length !== 1 || mine[0]!.msg !== own) {
					problems.push(
						`${role} ran ${mine.length}× for tx-1: ${mine.map((r) => r.msg).join(', ')}`
					);
				}
			}
			const total = await psql(`SELECT total FROM orders WHERE id = 'tx-1'`);
			if (total !== '12') problems.push(`orders row tx-1 has total ${total}`);
			const stored = await psql(
				`SELECT count(*) FROM shop_queue.messages WHERE convert_from(body, 'UTF8') LIKE '%"tx-1"%'`
			);
			if (stored !== '0') problems.push(`${stored} queue rows mention tx-1`);
			return {
				detail: 'repeated order rolled back (409), its job and event never stored',
				problems
			};
		}
	},

	/** Invalid payloads sent past the bus: dead-lettered as invalid in every group, orders keep flowing. */
	validation: {
		async run() {
			const raw = JSON.parse(
				await $`docker run --rm --network ${NETWORK} --user ${user} -e HOME=/tmp -e PKG=${pkg} -e DRIVER=${current} -e NAME=raw -v ${app}:/app:ro -w /app ${IMAGE} node shop.mjs raw`.text()
			) as { jobId: string; eventId: string };
			const orders = await postOrders('valid', 5, 0, 'mixed');
			const problems = rejected(orders);
			const left = await settled(orders.map((o) => o.id));
			if (left) problems.push(left);
			const queues = { email: raw.jobId, billing: raw.eventId, analytics: raw.eventId };
			const arrived = await until(
				async () => {
					const counts = await deadLetterCounts();
					return Object.keys(queues).every((q) => counts[q]?.waiting === 1);
				},
				20_000,
				500
			);
			if (!arrived) problems.push(`dead letters: ${JSON.stringify(await deadLetterCounts())}`);
			for (const [queue, id] of Object.entries(queues)) {
				const { body } = await api('POST', '/admin/purge', { queue });
				const letters: any[] = body.letters ?? [];
				const [letter] = letters;
				if (
					letters.length !== 1 ||
					letter.ceId !== id ||
					letter.reason !== 'invalid-message' ||
					letter.attempts !== 1 ||
					!letter.error
				) {
					problems.push(`${queue} dead letters: ${JSON.stringify(letters)}`);
				}
			}
			// Each group's process span of the invalid message: status ERROR, and a trace of its own.
			const processOf = (spans: Span[], role: string, id: string) =>
				spans.find(
					(s) =>
						s.service === role &&
						s.kind === KIND.CONSUMER &&
						!s.name.endsWith('.dlq') &&
						s.attrs['messaging.message.id'] === id
				);
			const consumers = Object.entries(queues).map(([queue, id]) => ({
				role: queue === 'email' ? 'worker' : queue,
				id
			}));
			let spans: Span[] = [];
			await until(
				async () => {
					spans = await readSpans();
					return consumers.every((c) => processOf(spans, c.role, c.id));
				},
				15_000,
				500
			);
			const errorTypes = new Set<unknown>();
			for (const c of consumers) {
				const span = processOf(spans, c.role, c.id);
				if (!span) problems.push(`${c.role}: no process span of the invalid message`);
				else if (span.status !== STATUS_ERROR || !span.attrs['error.type'] || span.parentSpanId) {
					problems.push(
						`${c.role} "${span.name}": status ${span.status}, error.type ${span.attrs['error.type']}, parent ${span.parentSpanId}`
					);
				} else errorTypes.add(span.attrs['error.type']);
			}
			const reached = (await allRuns()).flat().filter((r) => r.order === 'bad-1');
			if (reached.length) problems.push(`a handler ran for the invalid message ${reached.length}×`);
			const counts = await deadLetterCounts();
			if (Object.values(counts).some((s) => pending(s) !== 0)) {
				problems.push(`dead letters left: ${JSON.stringify(counts)}`);
			}
			return {
				detail: `1 invalid job and 1 invalid event dead-lettered as invalid-message in 3 groups (error.type ${[...errorTypes].join(', ')}), 5 orders through`,
				problems
			};
		}
	}
};

// --- the matrix --------------------------------------------------------------------------------

const results: string[] = [];
const report = (line: string) => {
	results.push(line);
	console.log(line);
};

async function runDriver(driver: DriverName, names: string[]) {
	current = driver;
	out = `${WORK}/runs/${driver}`;
	started.length = 0;
	worker = 'w1';
	generation = 1;
	for (const key of Object.keys(workerEnv)) delete workerEnv[key];
	await rm(out, { recursive: true, force: true });
	await mkdir(`${out}/otel`, { recursive: true });
	const startedAt = Date.now();
	try {
		await compose([
			'up',
			'-d',
			'--wait',
			'postgres',
			'collector',
			...drivers[driver].broker
		]).quiet();
		// Consumers first: their groups must exist before the first order is published.
		await Promise.all([
			startService('w1', 'worker'),
			startService('billing', 'billing'),
			startService('analytics', 'analytics')
		]);
		await startService('api', 'api');
		await $`docker run -d --name ${containerOf('client')} --label ${PROJECT}=1 --network ${NETWORK} --user ${user} -e HOME=/tmp -v ${app}:/app:ro -v ${out}:/out -w /app ${IMAGE} sleep 86400`.quiet();
		started.push('client');
		for (const name of names) {
			const scenario = scenarios[name]!;
			if (scenario.only && !scenario.only.includes(driver)) continue;
			const at = Date.now();
			let line: string;
			try {
				const { detail, problems } = await scenario.run();
				const took = `${((Date.now() - at) / 1000).toFixed(1)} s`;
				line = problems.length
					? `FAIL  ${driver.padEnd(9)} ${name.padEnd(15)} ${detail} (${took}): ${problems.join('; ')}`
					: `PASS  ${driver.padEnd(9)} ${name.padEnd(15)} ${detail} (${took})`;
			} catch (error) {
				const stderr = error instanceof $.ShellError ? `: ${error.stderr.toString().trim()}` : '';
				line = `FAIL  ${driver.padEnd(9)} ${name.padEnd(15)} ${(error as Error).message}${stderr}`;
			}
			report(line);
		}
	} catch (error) {
		const stderr = error instanceof $.ShellError ? `: ${error.stderr.toString().trim()}` : '';
		report(`FAIL  ${driver.padEnd(9)} setup: ${(error as Error).message}${stderr}`);
	} finally {
		// Each container's output stays next to the run's logs, for a failure's post-mortem.
		for (const name of started) {
			const { stdout, stderr } = await $`docker logs ${containerOf(name)}`.nothrow().quiet();
			await write(`${out}/${name}.container.log`, `${stdout}${stderr}`);
		}
		await removeContainers();
		await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
		console.log(`      ${driver}: ${((Date.now() - startedAt) / 1000).toFixed(0)} s`);
	}
}

const teardown = async () => {
	await removeContainers();
	await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
};
process.on('SIGINT', () => void teardown().then(() => process.exit(130)));

const standAt = Date.now();
try {
	const selected = (DRIVERS?.split(',') ?? Object.keys(drivers)) as DriverName[];
	const names = SCENARIOS?.split(',') ?? Object.keys(scenarios);
	for (const d of selected) if (!drivers[d]) throw new Error(`no driver "${d}"`);
	for (const n of names) if (!scenarios[n]) throw new Error(`no scenario "${n}"`);
	await mkdir(app, { recursive: true });
	await cp(new URL('app', import.meta.url).pathname, app, { recursive: true });
	await write(`${app}/package.json`, JSON.stringify({ private: true, type: 'module' }));
	await $`docker run --rm --user ${user} -e HOME=/tmp -v ${app}:/app -v ${TARBALL}:/stand/package.tgz:ro -w /app ${IMAGE} npm install --no-audit --no-fund --loglevel=error /stand/package.tgz ${packages}`.quiet();
	for (const driver of selected) await runDriver(driver, names);
} catch (error) {
	report(`FAIL  setup: ${(error as Error).message}`);
	if (error instanceof $.ShellError) console.log(error.stderr.toString());
} finally {
	await teardown();
}

const failed = results.filter((line) => line.startsWith('FAIL'));
const took = `${((Date.now() - standAt) / 60_000).toFixed(1)} min`;
console.log(
	failed.length
		? `app: ${failed.length} of ${results.length} failed (${took})`
		: `app: all ${results.length} passed (${took})`
);
process.exit(failed.length ? 1 : 0);
