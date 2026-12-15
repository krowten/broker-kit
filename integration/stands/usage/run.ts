// The usage stand: small programs that use the library the way the documentation shows, each one
// asserting its outcome, run on Node against real brokers. The documentation's code blocks are
// copied from the `// #region` fragments of these programs.
// Every step runs in a container, so the host needs Bun and Docker only.
// Run through `bun run stand usage`; README.md says what it checks and why.

import { $, write } from 'bun';
import { cp, mkdir } from 'node:fs/promises';

const { TARBALL, WORK } = process.env;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand usage`');

const PROJECT = 'bk-usage';
const IMAGE = 'node:24-alpine';
const PROGRAM_TIMEOUT_S = 150;
// The OpenTelemetry packages are pinned to the lines that agree on one `@opentelemetry/api`.
const packages = [
	'@opentelemetry/api@1.9.1',
	'@opentelemetry/core@2',
	'@opentelemetry/sdk-trace-base@2',
	'@opentelemetry/context-async-hooks@2',
	'@opentelemetry/sdk-metrics@2',
	'pg',
	'rhea',
	'@nats-io/transport-node',
	'@nats-io/jetstream',
	'redis',
	'zod',
	'typebox-standard-schema',
	'hono',
	'@hono/node-server',
	// The programs are type-checked too: the docs copy them.
	'typescript@^7',
	'@types/node',
	'@types/pg'
];

/** The programs, in the order they run. Each is one file; its exit code is its verdict. */
const programs = [
	'home.ts',
	'getting-started/main.ts',
	'jobs.ts',
	'events.ts',
	'retries.ts',
	'errors.ts',
	'types.ts',
	'recipes/periodic.ts',
	'recipes/idempotency.ts',
	'recipes/large-payloads.ts',
	'recipes/monitoring.ts',
	'tutorial/main.ts',
	'tutorial/orders.test.ts',
	'testing/send-email.test.ts',
	'testing/memory-server.test.ts',
	'testing/limits.test.ts',
	'testing/raw-message.test.ts',
	'opentelemetry.ts',
	'asyncapi/generate.ts',
	'writing-a-driver/conformance.test.ts',
	'writing-a-driver/conformance-redis.test.ts',
	'drivers/memory.ts',
	'drivers/postgres.ts',
	'drivers/rabbitmq.ts',
	'drivers/nats.ts',
	'drivers/redis.ts',
	'drivers/redis-cluster.ts',
	'readme-postgres.ts',
	'background-jobs.ts'
];

const user = `${process.getuid?.()}:${process.getgid?.()}`;
const app = `${WORK}/app`;
const compose = (args: string[]) =>
	$`docker compose -p ${PROJECT} -f ${new URL('compose.yaml', import.meta.url).pathname} ${args}`;

const failures: string[] = [];

await mkdir(app, { recursive: true });
await cp(new URL('app', import.meta.url).pathname, app, { recursive: true });
await write(`${app}/package.json`, JSON.stringify({ private: true, type: 'module' }));

try {
	const install =
		await $`docker run --rm --user ${user} -e HOME=/tmp -v ${app}:/app -v ${TARBALL}:/stand/broker-kit.tgz:ro -w /app ${IMAGE} npm install --no-audit --no-fund --loglevel=error /stand/broker-kit.tgz ${packages}`
			.nothrow()
			.quiet();
	report('install: the tarball and every peer', install.exitCode, install);
	if (install.exitCode !== 0) throw new Error('install failed');

	const types =
		await $`docker run --rm --user ${user} -e HOME=/tmp -v ${app}:/app -w /app ${IMAGE} npx tsc -p tsconfig.json --pretty false`
			.nothrow()
			.quiet();
	report('tsc: every program type-checks', types.exitCode, types);

	await compose(['up', '-d', '--wait']).quiet();
	const postgres = (await compose(['ps', '-q', 'postgres']).text()).trim();

	for (const program of programs) {
		await resetDatabase();
		const run =
			await $`docker run --rm --network container:${postgres} --user ${user} -e HOME=/tmp -e DATABASE_URL=postgres://broker_kit:broker_kit@localhost:5432/broker_kit -e PGHOST=localhost -e PGUSER=broker_kit -e PGPASSWORD=broker_kit -e PGDATABASE=broker_kit -v ${app}:/app -w /app ${IMAGE} timeout ${PROGRAM_TIMEOUT_S} node ${program}`
				.nothrow()
				.quiet();
		report(program, run.exitCode, run);
	}
} catch (error) {
	failures.push(String(error));
	console.log(String(error));
} finally {
	await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
}

console.log(failures.length ? `usage: ${failures.length} failed` : 'usage: all passed');
process.exit(failures.length ? 1 : 0);

/** Every program starts on an empty database: the PostgreSQL driver's tables are shared by name. */
async function resetDatabase() {
	await compose([
		'exec',
		'-T',
		'postgres',
		'psql',
		'-q',
		'-U',
		'broker_kit',
		'-d',
		'postgres',
		'-c',
		'DROP DATABASE IF EXISTS broker_kit WITH (FORCE)',
		'-c',
		'CREATE DATABASE broker_kit'
	]).quiet();
}

function report(
	name: string,
	exitCode: number,
	output: { stdout: Buffer | string; stderr: Buffer | string }
) {
	console.log(`${exitCode === 0 ? 'PASS' : 'FAIL'}  ${name}`);
	if (exitCode !== 0) {
		failures.push(name);
		console.log(`${output.stdout}${output.stderr}`.trim().replace(/^/gm, '      '));
	}
}
