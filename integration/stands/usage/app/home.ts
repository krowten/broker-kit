// The snippet of the documentation's front page and of the root README.
import assert from 'node:assert/strict';

import { until } from './wait.ts';

const sent: string[] = [];
const mailer = {
	send: async (to: string, subject: string) => void sent.push(`${to}: ${subject}`)
};

// #region home
import { createBus, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), subject: z.string() })
});

const bus = createBus({ driver: memory() });

bus.work(sendEmail, async ({ to, subject }) => {
	await mailer.send(to, subject);
});

await bus.enqueue(sendEmail, { to: 'ada@example.com', subject: 'Welcome' });
// #endregion

await until(() => sent.length === 1, 'the email');
assert.deepEqual(sent, ['ada@example.com: Welcome']);
await bus.close();
console.log('home: ok');
