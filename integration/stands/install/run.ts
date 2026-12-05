// The install stand: the packed tarball installed with npm the way a consumer does it.
// Every step runs in a container, so the host needs Bun and Docker only.
// Run through `bun run stand install`; README.md says what it checks and why.

import type { ShellPromise } from 'bun';

import { $, write } from 'bun';
import { cp, mkdir } from 'node:fs/promises';

const { TARBALL, WORK } = process.env;
if (!TARBALL || !WORK) throw new Error('run this through `bun run stand install`');

// npm, attw, publint and tsc run here; the runtimes below then load what it installed.
const TOOLING = 'node:24-alpine';
const RUNTIMES = {
	// The lowest version `engines` allows, then every line still supported upstream.
	node: ['node:22.17-alpine', 'node:24-alpine', 'node:26-alpine'],
	bun: ['oven/bun:1.4-alpine'],
	deno: ['denoland/deno:alpine-2.9.8']
};

const consumer = new URL('consumer', import.meta.url).pathname;

// Their broker clients are optional peers, so these must load without any client installed.
const withoutClient = ['.', 'memory', 'conformance', 'asyncapi', 'postgres', 'rabbitmq', 'redis'];
const every = [...withoutClient, 'nats'];
const peers = [
	'@opentelemetry/api',
	'pg',
	'rhea',
	'@nats-io/transport-node',
	'@nats-io/jetstream',
	'redis'
];
const toolchain = ['typescript@^7', '@types/node', '@types/pg', 'zod'];

// The package may be renamed: every specifier below comes from the tarball's own manifest.
const manifest = JSON.parse(
	new TextDecoder().decode((await $`tar -xzOf ${TARBALL} package/package.json`.quiet()).stdout)
) as { name: string; exports: Record<string, unknown> };
const NAME = manifest.name;

const failures: string[] = [];
const user = `${process.getuid?.()}:${process.getgid?.()}`;

/** Runs `command` in `image` with `dir` as the working directory and the tarball beside it. */
const inDocker = (image: string, dir: string, command: string[]) =>
	$`docker run --rm --user ${user} -e HOME=/tmp -v ${dir}:/app -v ${TARBALL}:/stand/broker-kit.tgz:ro -w /app ${image} ${command}`;

async function check(name: string, run: () => ShellPromise) {
	const { exitCode, stdout, stderr } = await run().nothrow().quiet();
	console.log(`${exitCode === 0 ? 'PASS' : 'FAIL'}  ${name}`);
	if (exitCode !== 0) {
		failures.push(name);
		console.log(`${stdout}${stderr}`.trim().replace(/^/gm, '      '));
	}
}

async function consumerAt(dir: string) {
	await mkdir(dir, { recursive: true });
	await cp(consumer, dir, { recursive: true });
	await write(`${dir}/package.json`, JSON.stringify({ private: true, type: 'module' }));
	return dir;
}

const npmInstall = (dir: string, packages: string[]) => () =>
	inDocker(TOOLING, dir, [
		'npm',
		'install',
		'--no-audit',
		'--no-fund',
		'--loglevel=error',
		'/stand/broker-kit.tgz',
		...packages
	]);

const minimal = await consumerAt(`${WORK}/minimal`);
const full = await consumerAt(`${WORK}/full`);

await check('attw: every subpath resolves under node16 and bundler', () =>
	inDocker(TOOLING, minimal, [
		'npx',
		'--yes',
		'@arethetypeswrong/cli@0.18.5',
		'--profile',
		'esm-only',
		'/stand/broker-kit.tgz'
	])
);
await check('publint: package.json, exports and files are publishable', () =>
	inDocker(TOOLING, minimal, [
		'npx',
		'--yes',
		'publint@0.3.25',
		'run',
		'--strict',
		'/stand/broker-kit.tgz'
	])
);

await check(
	'minimal install: broker-kit and @opentelemetry/api only',
	npmInstall(minimal, [peers[0]!])
);
for (const image of RUNTIMES.node) {
	await check(`${image}, import: subpaths load without their broker clients`, () =>
		inDocker(image, minimal, ['node', 'load.mjs', ...withoutClient])
	);
	await check(`${image}, require(esm): the same from CommonJS`, () =>
		inDocker(image, minimal, ['node', 'load.cjs', ...withoutClient])
	);
}

await check(
	'full install: every peer, typescript 7, zod',
	npmInstall(full, [...peers, ...toolchain])
);
for (const image of RUNTIMES.node) {
	await check(`${image}, import: every subpath`, () =>
		inDocker(image, full, ['node', 'load.mjs', ...every])
	);
}
for (const image of RUNTIMES.bun) {
	await check(`${image}, import: every subpath`, () =>
		inDocker(image, full, ['bun', 'load.mjs', ...every])
	);
}
for (const image of RUNTIMES.deno) {
	await check(`${image}, import: every subpath`, () =>
		inDocker(image, full, [
			'deno',
			'run',
			'--allow-all',
			'--node-modules-dir=manual',
			'load.mjs',
			...every
		])
	);
}
await typecheck('tsc, module nodenext, strictest flags', 'tsconfig.nodenext.json');
await typecheck('tsc, moduleResolution bundler', 'tsconfig.bundler.json');

await bundlers();

console.log(failures.length ? `${failures.length} failed` : 'install: all passed');
process.exit(failures.length ? 1 : 0);

// skipLibCheck is off so that our declarations get checked, which also checks every other
// package's. Their errors are not ours to fix: they are printed, and only errors in usage.ts or in
// broker-kit's own declarations fail the check.
async function typecheck(name: string, config: string) {
	const { exitCode, stdout } = await inDocker(TOOLING, full, [
		'npx',
		'tsc',
		'-p',
		config,
		'--pretty',
		'false'
	])
		.nothrow()
		.quiet();
	const errors = stdout
		.toString()
		.split('\n')
		.filter((line) => /^\S+\(\d+,\d+\): error/.test(line));
	const foreign = errors.filter((line) => /^node_modules\/(?!broker-kit\/)/.test(line));
	const ours = errors.filter((line) => !foreign.includes(line));
	const ok = exitCode === 0 || (errors.length > 0 && ours.length === 0);
	console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}`);
	for (const line of foreign) console.log(`      other package: ${line}`);
	if (!ok) {
		failures.push(name);
		console.log(stdout.toString().trim().replace(/^/gm, '      '));
	}
}

// Bundlers: a server bundle of the consumer, run with Node. Dependencies are bundled (the usual
// serverless setup), then Vite's default SSR build keeps them external.
async function bundlers() {
	const dir = await consumerAt(`${WORK}/bundle`);
	const bundlePackages = [...peers, 'esbuild@0.28.2', 'vite@8.3.8'];
	await check('bundlers install: every peer, esbuild, vite', npmInstall(dir, bundlePackages));

	const specifier = (subpath: string) => (subpath === '.' ? NAME : `${NAME}/${subpath}`);
	const subpaths = Object.keys(manifest.exports)
		.filter((key) => key !== './package.json')
		.map((key) => key.slice(2) || '.');
	const imports = subpaths.map((subpath, i) => `import * as m${i} from '${specifier(subpath)}';`);

	// Every subpath, the in-memory roundtrip, and every driver built with its real client. Nothing
	// connects: constructing a driver only reads the client, so no broker is needed.
	await write(
		`${dir}/all.mjs`,
		`${imports.join('\n')}
import { createBus, defineJob } from '${NAME}';
import { memory } from '${NAME}/memory';
import { nats } from '${NAME}/nats';
import { postgres } from '${NAME}/postgres';
import { rabbitmq } from '${NAME}/rabbitmq';
import { redis } from '${NAME}/redis';
import { connect } from '@nats-io/transport-node';
import { Pool } from 'pg';
import { createClient } from 'redis';
import rhea from 'rhea';

const empty = [${subpaths.map((_, i) => `m${i}`).join(', ')}].findIndex((m) => !Object.keys(m).length);
if (empty >= 0) throw new Error('a subpath exports nothing');

const pool = new Pool({ connectionString: 'postgres://localhost/app' });
const client = createClient({ url: 'redis://localhost:6379' });
if (typeof connect !== 'function') throw new Error('nats connect is missing');
const drivers = [
	memory(),
	postgres({ pool }),
	rabbitmq({ connect: () => rhea.connect({ host: 'localhost', port: 5672 }) }),
	nats({ connection: { info: { max_payload: 1024 } } }),
	redis({ client })
];
if (drivers.some((driver) => typeof driver.name !== 'string')) throw new Error('driver without a name');
await pool.end();

const schema = { '~standard': { version: 1, vendor: 'stand', validate: (value) => ({ value }) } };
const bus = createBus({ driver: memory(), source: 'bundle-stand' });
const job = defineJob({ name: 'stand.ping', schema });
const { promise, resolve } = Promise.withResolvers();
const worker = bus.work(job, resolve);
await worker.ready;
await bus.enqueue(job, { n: 1 });
if ((await promise).n !== 1) throw new Error('wrong payload');
await worker.close();
await bus.close();
console.log('drivers: ' + drivers.map((driver) => driver.name).join(', ') + '; the job ran');
`
	);
	// Only `createBus` and the memory driver, for the tree-shaking check.
	await write(
		`${dir}/memory.mjs`,
		`import { createBus } from '${NAME}';
import { memory } from '${NAME}/memory';
const bus = createBus({ driver: memory(), source: 'bundle-stand' });
await bus.close();
console.log('memory only');
`
	);
	// Top-level await is not allowed in CommonJS, so the CJS entry wraps the same code.
	const all = await Bun.file(`${dir}/all.mjs`).text();
	const lines = all.split('\n');
	const head = lines.filter((line) => line.startsWith('import '));
	await write(
		`${dir}/all.cjs-entry.mjs`,
		`${head.join('\n')}\n(async () => {\n${lines.filter((line) => !line.startsWith('import ')).join('\n')}\n})();\n`
	);

	const esbuild =
		(entry: string, out: string, ...flags: string[]) =>
		() =>
			inDocker(TOOLING, dir, [
				'npx',
				'esbuild',
				entry,
				'--bundle',
				'--platform=node',
				'--log-level=warning',
				`--outfile=out/${out}`,
				...flags
			]);
	const runNode = (image: string, file: string) => () =>
		inDocker(image, dir, ['node', `out/${file}`]);
	const size = async (file: string) =>
		`${Math.round((await Bun.file(`${dir}/out/${file}`).size) / 1024)} KiB`;

	// esbuild's ESM output has no `require`, so a bundled CommonJS dependency that calls it (pg, rhea
	// and the nkeys of the NATS client do) fails with "Dynamic require is not supported" unless the
	// bundle carries the banner below. That is esbuild's own limit for every CommonJS dependency, not
	// something the package can fix, so the stand builds the recipe that works.
	await check(
		'esbuild esm, dependencies bundled, createRequire banner: build',
		esbuild(
			'all.mjs',
			'all.esm-banner.mjs',
			'--format=esm',
			"--banner:js=import{createRequire as __cr}from'node:module';const require=__cr(import.meta.url);"
		)
	);
	for (const image of RUNTIMES.node.slice(0, 2)) {
		await check(`${image}, esbuild esm bundle runs`, runNode(image, 'all.esm-banner.mjs'));
	}
	await check(
		'esbuild esm, dependencies external: build',
		esbuild('all.mjs', 'all.ext.mjs', '--format=esm', '--packages=external')
	);
	await check(`${TOOLING}, esbuild esm external bundle runs`, runNode(TOOLING, 'all.ext.mjs'));
	await check(
		'esbuild cjs, dependencies bundled: build',
		esbuild('all.cjs-entry.mjs', 'all.cjs', '--format=cjs')
	);
	await check(`${TOOLING}, esbuild cjs bundle runs`, runNode(TOOLING, 'all.cjs'));

	const vite = (config: string) => () =>
		inDocker(TOOLING, dir, ['npx', 'vite', 'build', '--config', config, '--logLevel', 'warn']);
	for (const [label, noExternal] of [
		['dependencies external (default)', false],
		['dependencies bundled', true]
	] as const) {
		const out = noExternal ? 'vite-bundled' : 'vite-external';
		await write(
			`${dir}/${out}.config.mjs`,
			`export default {
	logLevel: 'warn',
	build: { ssr: 'all.mjs', outDir: 'out/${out}', emptyOutDir: true, minify: false,
		rollupOptions: { output: { entryFileNames: 'all.mjs' } } },
${noExternal ? '	ssr: { noExternal: true }\n' : ''}};
`
		);
		await check(`vite ssr, ${label}: build`, vite(`${out}.config.mjs`));
		await check(`${TOOLING}, vite ssr bundle, ${label}, runs`, runNode(TOOLING, `${out}/all.mjs`));
	}

	// sideEffects: false: a program that imports only createBus and the memory driver must not carry
	// any other driver or its client.
	await check(
		'esbuild esm, memory only: build',
		esbuild('memory.mjs', 'memory.mjs', '--format=esm')
	);
	await check(`${TOOLING}, memory-only bundle runs`, runNode(TOOLING, 'memory.mjs'));
	const bundle = await Bun.file(`${dir}/out/memory.mjs`)
		.text()
		.catch(() => '');
	const markers: Record<string, string> = {
		postgres: 'broker_kit',
		rabbitmq: 'amqp:not-found',
		nats: 'nats driver is closed',
		redis: 'redis driver is closed',
		'pg client': 'pg-pool',
		'rhea client': 'rhea',
		'nats client': 'JetStreamApiError',
		'redis client': 'SocketClosedUnexpectedlyError',
		asyncapi: 'asyncapi',
		conformance: 'conformanceScenarios'
	};
	for (const [what, marker] of Object.entries(markers)) {
		const found = bundle.includes(marker);
		console.log(
			`${bundle && !found ? 'PASS' : 'FAIL'}  memory-only bundle has no ${what} (looked for ${JSON.stringify(marker)})`
		);
		if (!bundle || found) failures.push(`tree-shaking: ${what}`);
	}
	console.log(
		`      bundle sizes: every subpath ${await size('all.esm-banner.mjs')}, memory only ${await size('memory.mjs')}`
	);
}
