// Handlers and producers in modules of their own, typed from the contract.
import assert from 'node:assert/strict';

import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { sendEmail } from './testing/contracts.ts';
import { until } from './wait.ts';

const outbox: string[] = [];
const mailer = { send: async (to: string, _template: string) => void outbox.push(to) };

// #region types-handler
import type { HandlerContext, PayloadInput, PayloadOutput } from 'broker-kit';

// What a worker receives: the schema's output.
export async function handleSendEmail(
	payload: PayloadOutput<typeof sendEmail>,
	ctx: HandlerContext
) {
	if (ctx.attempt > 1) console.log(`retrying ${ctx.id}`);
	await mailer.send(payload.to, payload.template);
}

// What a producer passes: the schema's input.
export function welcomeEmail(to: string): PayloadInput<typeof sendEmail> {
	return { to, template: 'welcome' };
}
// #endregion

const bus = createBus({ driver: memory(), source: 'types' });
// #region types-wire
bus.work(sendEmail, handleSendEmail);
await bus.enqueue(sendEmail, welcomeEmail('ada@example.com'));
// #endregion
await until(() => outbox.length === 1, 'the welcome email');
assert.deepEqual(outbox, ['ada@example.com']);
await bus.close();
console.log('types: ok');
