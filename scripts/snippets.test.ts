import { describe, expect, test } from 'bun:test';

import { extractRegion, renderSnippets } from './snippets.ts';

const source = [
	'import { x } from "y";',
	'',
	'async function main() {',
	'	// #region enqueue',
	'	await bus.enqueue(job, { n: 1 });',
	'	// #region inner',
	'',
	'	await bus.close();',
	'	// #endregion',
	'	// #endregion',
	'	assert.ok(true);',
	'}',
	'# region py',
	'print("hi")',
	'# endregion'
].join('\n');

const read = async (path: string) => {
	if (path !== 'stand/app.ts') throw new Error(`no such file: ${path}`);
	return source;
};

describe('extractRegion', () => {
	test('dedents and drops nested markers', () => {
		expect(extractRegion(source, 'enqueue')).toEqual([
			'await bus.enqueue(job, { n: 1 });',
			'',
			'await bus.close();'
		]);
	});

	test('reads Python regions', () => {
		expect(extractRegion(source, 'py')).toEqual(['print("hi")']);
	});

	test('fails on a missing or unclosed region', () => {
		expect(() => extractRegion(source, 'nope')).toThrow(/no region "nope"/);
		expect(() => extractRegion('// #region open\ncode', 'open')).toThrow(/no #endregion/);
	});
});

describe('renderSnippets', () => {
	test('refuses a path that leaves the repository', async () => {
		const page = ['<!-- snippet: ../secret.ts#x -->', '```ts', '```'].join('\n');
		await expect(renderSnippets(page, async () => '')).rejects.toThrow(/inside the repository/);
	});

	test('replaces a Markdown block and leaves the rest alone', async () => {
		const page = [
			'Intro.',
			'',
			'<!-- snippet: stand/app.ts#inner -->',
			'```ts',
			'old code',
			'```',
			'',
			'```sh',
			'bun install',
			'```'
		].join('\n');
		const { text, blocks } = await renderSnippets(page, read);
		expect(blocks).toBe(1);
		expect(text).toBe(
			[
				'Intro.',
				'',
				'<!-- snippet: stand/app.ts#inner -->',
				'```ts',
				'',
				'await bus.close();',
				'```',
				'',
				'```sh',
				'bun install',
				'```'
			].join('\n')
		);
		expect((await renderSnippets(text, read)).text).toBe(text);
	});

	test('keeps the blank line the formatter puts after the marker', async () => {
		const page = '<!-- snippet: stand/app.ts#py -->\n\n```py\nold\n```';
		expect((await renderSnippets(page, read)).text).toBe(
			'<!-- snippet: stand/app.ts#py -->\n\n```ts\nprint("hi")\n```'
		);
	});

	test('keeps the JSDoc prefix', async () => {
		const comment = [
			'/**',
			' * Sends a job.',
			' *',
			' * @example',
			' * <!-- snippet: stand/app.ts#enqueue -->',
			' * ```ts',
			' * stale',
			' * ```',
			' */'
		].join('\n');
		const { text } = await renderSnippets(comment, read);
		expect(text.split('\n').slice(4, 10)).toEqual([
			' * <!-- snippet: stand/app.ts#enqueue -->',
			' * ```ts',
			' * await bus.enqueue(job, { n: 1 });',
			' *',
			' * await bus.close();',
			' * ```'
		]);
	});

	test('fails on a marker without a code block', async () => {
		await expect(renderSnippets('<!-- snippet: stand/app.ts#py -->\ntext', read)).rejects.toThrow(
			/not followed by a fenced code block/
		);
	});
});
