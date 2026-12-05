// Runs the tutorial the way its page says: migrate, start the worker and the API as processes, place
// orders over HTTP, check the emails and invoices, stop both with SIGTERM and expect a clean exit.
import type { ChildProcess } from 'node:child_process';

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';

import pg from 'pg';

const { DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit' } = process.env;
const PORT = '3123';
const here = new URL('.', import.meta.url).pathname;
const db = new pg.Pool({ connectionString: DATABASE_URL });

const start = (file: string) => {
	const child = spawn('node', [`${here}${file}`], {
		env: { ...process.env, DATABASE_URL, PORT, SERVICE: 'tutorial' },
		stdio: ['ignore', 'pipe', 'inherit']
	});
	child.stdout!.on('data', (chunk) => process.stdout.write(`${file}: ${chunk}`));
	return child;
};
const exited = async (child: ChildProcess) => {
	const timer = setTimeout(() => child.kill('SIGKILL'), 15_000);
	const [code] = await once(child, 'exit');
	clearTimeout(timer);
	return code as number | null;
};
const until = async (check: () => Promise<boolean>, what: string) => {
	const deadline = Date.now() + 20_000;
	while (!(await check().catch(() => false))) {
		if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
		await new Promise((resolve) => setTimeout(resolve, 100));
	}
};
const count = async (table: string) =>
	(await db.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0]!.n as number;

assert.equal(await exited(start('migrate.ts')), 0);
// The worker first: an event reaches the groups that exist when it is published.
const worker = start('worker.ts');
await until(
	async () =>
		(await db.query("SELECT 1 FROM broker_kit.groups WHERE grp = 'billing'")).rowCount === 1,
	'the worker'
);
const api = start('server.ts');
const post = (body: unknown) =>
	fetch(`http://localhost:${PORT}/orders`, {
		method: 'POST',
		headers: { 'content-type': 'application/json' },
		body: JSON.stringify(body)
	});
await until(async () => (await fetch(`http://localhost:${PORT}/health`)).ok, 'the API');

assert.equal((await post({ email: 'ada@example.com', total: 42 })).status, 201);
assert.equal((await post({ email: 'grace@example.com', total: 7.5 })).status, 201);
assert.equal((await post({ email: 'nobody', total: 1 })).status, 400);

await until(async () => (await count('invoices')) === 2, 'two invoices');
await until(async () => (await count('sent_emails')) === 2, 'two emails');
assert.equal(await count('orders'), 2);

// Listen for both exits before the signals: the first may exit while the other is awaited.
const apiExit = exited(api);
const workerExit = exited(worker);
api.kill('SIGTERM');
worker.kill('SIGTERM');
assert.equal(await apiExit, 0, 'the API exits on SIGTERM');
assert.equal(await workerExit, 0, 'the worker exits on SIGTERM');
await db.end();
console.log('tutorial: ok');
