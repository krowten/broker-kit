// Imports the given subpaths of broker-kit, then runs one job through the in-memory driver.
// Usage: <runtime> load.mjs <subpath...>, e.g. `node load.mjs . memory postgres`.

import { roundtrip } from './roundtrip.mjs';

const args = typeof Deno === 'undefined' ? process.argv.slice(2) : Deno.args;
for (const subpath of args) {
	const specifier = subpath === '.' ? 'broker-kit' : `broker-kit/${subpath}`;
	const module = await import(specifier);
	if (!Object.keys(module).length) throw new Error(`${specifier} exports nothing`);
}
await roundtrip();
console.log(`loaded ${args.length} subpaths, the job ran`);
