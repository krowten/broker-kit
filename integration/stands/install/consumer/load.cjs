// The same as load.mjs from CommonJS: Node loads the ESM package through require(esm).
// Usage: node load.cjs <subpath...>

const { roundtrip } = require('./roundtrip.mjs');

const subpaths = process.argv.slice(2);
for (const subpath of subpaths) {
	const specifier = subpath === '.' ? 'broker-kit' : `broker-kit/${subpath}`;
	if (!Object.keys(require(specifier)).length) throw new Error(`${specifier} exports nothing`);
}
roundtrip().then(
	() => console.log(`required ${subpaths.length} subpaths, the job ran`),
	(error) => {
		console.error(error);
		process.exit(1);
	}
);
