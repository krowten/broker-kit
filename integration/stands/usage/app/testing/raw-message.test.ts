// A handler fed with the bytes another service would send.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { sendEmail } from './contracts.ts';

test('a message from another service reaches the handler', async () => {
	const received: { to: string; source: string; type: string }[] = [];
	const handler = async (
		payload: { to: string },
		ctx: { event: { source: string; type: string } }
	) => void received.push({ to: payload.to, source: ctx.event.source, type: ctx.event.type });

	// #region testing-raw-message
	const driver = memory();
	const bus = createBus({ driver });
	await bus.work(sendEmail, handler).ready;

	await driver.publish([
		{
			id: 'py-1',
			topic: 'email.send',
			headers: {
				'ce-specversion': '1.0',
				'ce-id': 'py-1',
				'ce-source': 'billing',
				'ce-type': 'email.send',
				'content-type': 'application/json'
			},
			body: new TextEncoder().encode(JSON.stringify({ to: 'ada@example.com', template: 'invoice' }))
		}
	]);
	// #endregion

	for (let i = 0; i < 400 && !received.length; i++) await new Promise((r) => setTimeout(r, 5));
	assert.deepEqual(received, [{ to: 'ada@example.com', source: 'billing', type: 'email.send' }]);
	await bus.close();
});
