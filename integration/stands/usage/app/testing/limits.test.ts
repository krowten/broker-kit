// A wrapped driver with tighter capabilities shows what the real backend would refuse.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { sendEmail } from './contracts.ts';

const payload = { to: 'ada@example.com', template: 'welcome' };

test('a driver without deduplication rejects a dedupKey', async () => {
	await assert.rejects(async () => {
		// #region testing-limits
		const base = memory();
		const likeProduction = { ...base, capabilities: { ...base.capabilities, dedup: null } };
		const bus = createBus({ driver: likeProduction });

		// Throws: the driver does not deduplicate.
		await bus.enqueue(sendEmail, payload, { dedupKey: 'x' });
		// #endregion
	}, /dedup/i);
});
