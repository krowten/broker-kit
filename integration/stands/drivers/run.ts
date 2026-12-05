// The drivers stand: the conformance suite of the installed package, on Node, against the oldest
// broker and client versions we claim and against the latest. One broker at a time; the suite runs
// in a node:24-alpine container on the compose project's network.
// Run through `bun run stand drivers`; README.md says what it checks and why.

import { $, write } from 'bun';
import { cp, mkdir } from 'node:fs/promises';

const { TARBALL, WORK, DRIVERS } = process.env;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand drivers`');

const PROJECT = 'bk-drivers';
const IMAGE = 'node:24-alpine';
const composeFile = new URL('compose.yaml', import.meta.url).pathname;
const compose = (args: string[]) => $`docker compose -p ${PROJECT} -f ${composeFile} ${args}`;

// The lowest version each peer range in package.json allows, and the newest inside the range.
// NATS needs 3.2.0: earlier clients drop `schedule` on publish silently, so `notBefore` never fires
// (found by this stand), and the two @nats-io packages must stay on the same version.
// rhea needs 3.0.5: earlier versions encode the annotations of the `modified` outcome with string
// keys instead of symbols, and RabbitMQ drops retry delays and dead letters (found by this stand).
const clients = {
	lowest: [
		'pg@8.13.0',
		'rhea@3.0.5',
		'@nats-io/transport-node@3.2.0',
		'@nats-io/jetstream@3.2.0',
		'redis@6.0.0'
	],
	latest: ['pg@8', 'rhea@3', '@nats-io/transport-node@3', '@nats-io/jetstream@3', 'redis@6']
};

// The lowest broker goes with the lowest clients and the latest with the latest.
const matrix = [
	{ driver: 'postgres', min: 'postgres-min', latest: 'postgres-latest' },
	{ driver: 'rabbitmq', min: 'rabbitmq-min', latest: 'rabbitmq-latest' },
	{ driver: 'nats', min: 'nats-min', latest: 'nats-latest' },
	{ driver: 'redis', min: 'redis-min', latest: 'redis-latest' }
].filter((row) => !DRIVERS || DRIVERS.split(',').includes(row.driver));

const user = `${process.getuid?.()}:${process.getgid?.()}`;
const docker = (dir: string, extra: string[], command: string[]) =>
	$`docker run --rm --user ${user} -e HOME=/tmp ${extra} -v ${dir}:/app -v ${TARBALL}:/stand/broker-kit.tgz:ro -w /app ${IMAGE} ${command}`;

const results: string[] = [];
const report = (line: string) => (results.push(line), console.log(line));

try {
	for (const [kind, packages] of Object.entries(clients)) {
		const dir = `${WORK}/${kind}`;
		await mkdir(dir, { recursive: true });
		await cp(new URL('suite.mjs', import.meta.url).pathname, `${dir}/suite.mjs`);
		await write(`${dir}/package.json`, JSON.stringify({ private: true, type: 'module' }));
		await docker(
			dir,
			[],
			[
				'npm',
				'install',
				'--no-audit',
				'--no-fund',
				'--loglevel=error',
				'/stand/broker-kit.tgz',
				...packages
			]
		).quiet();
	}

	for (const { driver, ...services } of matrix) {
		for (const [kind, service] of [
			['lowest', services.min],
			['latest', services.latest]
		] as const) {
			const label = `${driver.padEnd(8)} ${service.padEnd(16)} clients ${kind}`;
			try {
				await compose(['up', '-d', '--wait', service]).quiet();
				const image = (await compose(['ps', '--format', '{{.Image}}', service]).text()).trim();
				const { stdout } = await docker(
					`${WORK}/${kind}`,
					['--network', `${PROJECT}_default`],
					['node', 'suite.mjs', driver, service]
				).quiet();
				const lines = stdout.toString().trim().split('\n');
				const { pass, fail, skip } = JSON.parse(
					lines.find((l) => l.startsWith('RESULT '))!.slice(7)
				);
				const counts = `${pass} passed, ${fail} failed, ${skip} skipped`;
				report(`${fail ? 'FAIL' : 'PASS'}  ${label} (${image}): ${counts}`);
				for (const line of lines.filter((l) => l.startsWith('FAILED ')))
					console.log(`      ${line.slice(7)}`);
			} catch (error) {
				const message =
					error instanceof $.ShellError ? `${error.stdout}${error.stderr}`.trim() : String(error);
				report(`FAIL  ${label}: ${message}`);
			} finally {
				await compose(['rm', '-sfv', service]).nothrow().quiet();
			}
		}
	}
} catch (error) {
	report(`FAIL  setup: ${error instanceof $.ShellError ? error.stderr.toString() : error}`);
} finally {
	await compose(['down', '-v', '--remove-orphans']).nothrow().quiet();
}

const failed = results.filter((line) => line.startsWith('FAIL'));
console.log(
	failed.length
		? `drivers: ${failed.length} of ${results.length} failed`
		: `drivers: all ${results.length} passed`
);
process.exit(failed.length ? 1 : 0);
