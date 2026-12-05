// Builds and packs the library once, then runs each named stand against that tarball.
// Usage: bun run stand <name...>

import { $, Glob } from 'bun';
import { existsSync } from 'node:fs';

const root = new URL('..', import.meta.url).pathname;
const library = new URL('../../packages/broker-kit', import.meta.url).pathname;
const work = `${root}.work`;

const names = process.argv.slice(2);
if (!names.length) {
	console.error('usage: bun run stand <name...>');
	process.exit(2);
}
for (const name of names) {
	if (!existsSync(`${root}stands/${name}/run.ts`)) {
		console.error(`no stand "${name}" in stands/`);
		process.exit(2);
	}
}

// Each run packs into a directory of its own and each stand clears only its own directory, so two
// runs of different stands at the same time do not delete each other's files.
const pack = `${work}/pack-${process.pid}`;
await $`rm -rf ${pack} && mkdir -p ${pack}`;
await $`bun run build`.cwd(library).quiet();
await $`bun pm pack --destination ${pack}`.cwd(library).quiet();
const [tarball] = [...new Glob('*.tgz').scanSync({ cwd: pack, absolute: true })];
if (!tarball) throw new Error(`bun pm pack left no tarball in ${pack}`);

const failed: string[] = [];
for (const name of names) {
	console.log(`\n=== stand ${name}`);
	await $`rm -rf ${work}/${name}`;
	const { exitCode } = await $`bun ${root}stands/${name}/run.ts`
		.env({ ...process.env, TARBALL: tarball, WORK: `${work}/${name}` })
		.nothrow();
	if (exitCode !== 0) failed.push(name);
}

await $`rm -rf ${pack}`;
console.log(failed.length ? `\nFAILED: ${failed.join(', ')}` : `\nall ${names.length} passed`);
process.exit(failed.length ? 1 : 0);
