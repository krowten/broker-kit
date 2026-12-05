// The snippet of the package README: the same job on PostgreSQL. `new Pool()` reads PGHOST,
// PGUSER, PGPASSWORD and PGDATABASE from the environment, which the stand sets.
import assert from 'node:assert/strict';

import { until } from './wait.ts';

const sent: string[] = [];
const mailer = {
	send: async (to: string, subject: string) => void sent.push(`${to}: ${subject}`)
};

// #region readme-postgres
import { createBus, defineJob } from 'broker-kit';
import { postgres } from 'broker-kit/postgres';
import { Pool } from 'pg';
import { z } from 'zod';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), subject: z.string() })
});

const bus = createBus({ driver: postgres({ pool: new Pool() }), source: 'shop' });

bus.work(sendEmail, async ({ to, subject }) => {
	await mailer.send(to, subject);
});

await bus.enqueue(sendEmail, { to: 'ada@example.com', subject: 'Welcome' });
// #endregion

await until(() => sent.length === 1, 'the email');
assert.deepEqual(sent, ['ada@example.com: Welcome']);
await bus.close();
// The pool was created inline, as the README shows it, so the process ends it.
process.exit(0);
