// Copies code regions from the integration stand into the documentation, the way MarkdownSnippets
// does for the NServiceBus docs: the stand runs the code, the docs only show it.
//
// In code:  `// #region <name>` … `// #endregion` (TypeScript, Go), `# region <name>` … `# endregion` (Python).
// In docs:  `<!-- snippet: <path from the repo root>#<name> -->` on the line above a fenced block,
//           in Markdown pages and in JSDoc comments (prefixed with ` * `). The block is replaced.
//
// Usage: bun scripts/snippets.ts           rewrite every out-of-date block
//        bun scripts/snippets.ts --check   fail if any block is out of date (CI)

import { file, Glob, write } from 'bun';

const targets = [
	'README.md',
	'packages/broker-kit/README.md',
	'docs/**/*.md',
	'packages/broker-kit/src/**/*.ts'
];
// The API pages are generated from the JSDoc, which is a target itself: run `bun run docs:generate`
// after this script changes an `@example`.
const ignored = /^docs\/api\/|\.test\.ts$/;

const languages: Record<string, string> = {
	ts: 'ts',
	mts: 'ts',
	js: 'js',
	mjs: 'js',
	py: 'py',
	go: 'go'
};

const regionStart = /^\s*(?:\/\/|#)\s*#?\s*region\s+(\S+)\s*$/;
const regionEnd = /^\s*(?:\/\/|#)\s*#?\s*endregion\b/;

/** The lines of region `name` in `source`, without nested region markers, dedented. */
export function extractRegion(source: string, name: string, where = 'source'): string[] {
	const lines = source.split('\n');
	const start = lines.findIndex((line) => regionStart.exec(line)?.[1] === name);
	if (start === -1) throw new Error(`no region "${name}" in ${where}`);
	const body: string[] = [];
	let depth = 0;
	let closed = false;
	for (const line of lines.slice(start + 1)) {
		if (regionStart.test(line)) {
			depth++;
		} else if (!regionEnd.test(line)) {
			body.push(line);
		} else if (depth-- === 0) {
			closed = true;
			break;
		}
	}
	if (!closed) throw new Error(`region "${name}" in ${where} has no #endregion`);
	while (body.length && !body.at(-1)!.trim()) body.pop();
	const indent = Math.min(
		...body.filter((line) => line.trim()).map((line) => line.match(/^\s*/)![0].length)
	);
	return body.map((line) => line.slice(indent));
}

// A marker, then a fence opened and closed with the same prefix (empty in Markdown, ` * ` in JSDoc).
// The formatter puts a blank line between an HTML comment and a fence in Markdown; it is kept.
const block =
	/^([ \t]*(?:\* ?)?)<!-- snippet: (\S+?)#([\w-]+) -->\n((?:[ \t]*\*?[ \t]*\n)?)\1(`{3,})[^\n]*\n[\s\S]*?^\1\5[ \t]*$/gm;

/** Replaces every marked block in `text` with its region. Throws on a missing source or region. */
export async function renderSnippets(
	text: string,
	read: (path: string) => Promise<string>
): Promise<{ text: string; blocks: number }> {
	const markers = text.match(/<!-- snippet:/g)?.length ?? 0;
	const matches = [...text.matchAll(block)];
	if (markers !== matches.length) {
		throw new Error('a snippet marker is not followed by a fenced code block');
	}
	let updated = text;
	for (const [whole, prefix, source, name, gap, fence] of matches as unknown as string[][]) {
		// A marker in a contributed page must not read files outside the repository.
		if (source!.startsWith('/') || source!.split('/').includes('..')) {
			throw new Error(`snippet path must stay inside the repository: ${source}`);
		}
		const code = extractRegion(await read(source!), name!, source);
		const language = languages[source!.split('.').pop()!] ?? '';
		const pad = (line: string) => (line ? `${prefix}${line}` : prefix!.trimEnd());
		const fresh = [
			`${prefix}<!-- snippet: ${source}#${name} -->\n${gap}${prefix}${fence}${language}`,
			...code.map(pad),
			`${prefix}${fence}`
		].join('\n');
		updated = updated.replace(whole!, () => fresh);
	}
	return { text: updated, blocks: matches.length };
}

if (import.meta.main) {
	const root = new URL('..', import.meta.url).pathname;
	const check = process.argv.includes('--check');
	const read = async (path: string) => {
		const source = file(`${root}${path}`);
		if (!(await source.exists())) throw new Error(`no such file: ${path}`);
		return source.text();
	};
	let blocks = 0;
	const stale: string[] = [];
	const errors: string[] = [];
	for (const pattern of targets) {
		for await (const path of new Glob(pattern).scan({ cwd: root })) {
			if (ignored.test(path)) continue;
			const text = await file(`${root}${path}`).text();
			if (!text.includes('<!-- snippet:')) continue;
			try {
				const result = await renderSnippets(text, read);
				blocks += result.blocks;
				if (result.text === text) continue;
				stale.push(path);
				if (!check) await write(`${root}${path}`, result.text);
			} catch (error) {
				errors.push(`${path}: ${(error as Error).message}`);
			}
		}
	}
	for (const path of stale) console.log(`${check ? 'out of date' : 'updated'}: ${path}`);
	for (const error of errors) console.error(`error: ${error}`);
	console.log(
		`${blocks} snippet(s) in docs, ${stale.length} file(s) ${check ? 'out of date' : 'updated'}`
	);
	if (check && stale.length) console.error('Run `bun run snippets` and commit the result.');
	if (errors.length || (check && stale.length)) process.exit(1);
}
