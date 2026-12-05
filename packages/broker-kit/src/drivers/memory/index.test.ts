import { sleep } from 'bun';
import { expect, test } from 'bun:test';

import { conformanceScenarios } from '../../conformance/index.ts';
import { createMemoryServer, memory } from './index.ts';

// One server for every scenario, like a shared live broker; scenarios use unique names.
const server = createMemoryServer();

for (const s of await conformanceScenarios({
	createDriver: () => memory({ server }),
	leaseMs: 300
})) {
	(s.skip ? test.skip : test)(s.name, s.run, 20_000);
}

test('a dedupKey is accepted again once the window has passed', async () => {
	const driver = memory({ dedupWindowMs: 50 });
	const controller = new AbortController();
	try {
		await driver.ensure({ topics: [{ name: 't', groups: ['g'] }] });
		const send = (id: string) =>
			driver.publish([{ id, topic: 't', headers: {}, body: new Uint8Array(), dedupKey: 'k' }]);
		await send('a');
		await send('b');
		await sleep(80);
		await send('c');
		const ids: string[] = [];
		const subscription = {
			topic: 't',
			group: 'g',
			maxInFlight: 10,
			leaseMs: 1000,
			deadLetterTopic: 't.g.dlq'
		};
		for await (const delivery of driver.consume(subscription, controller.signal)) {
			ids.push(delivery.id);
			await delivery.ack();
			if (ids.length === 2) break;
		}
		expect(ids).toEqual(['a', 'c']);
	} finally {
		controller.abort();
		await driver.close();
	}
});

test('consume on a group that was never ensured asks for ensure()', async () => {
	const driver = memory();
	await driver.ensure({ topics: [{ name: 't', groups: ['g'] }] });
	const subscription = {
		topic: 't',
		group: 'other',
		maxInFlight: 1,
		leaseMs: 1000,
		deadLetterTopic: 't.other.dlq'
	};
	await expect(
		driver.consume(subscription, new AbortController().signal)[Symbol.asyncIterator]().next()
	).rejects.toThrow(/does not exist: call ensure\(\)/);
});

test('a message over maxMessageBytes is rejected and names the size', async () => {
	const driver = memory();
	await driver.ensure({ topics: [{ name: 't', groups: ['g'] }] });
	const body = new Uint8Array(driver.capabilities.maxMessageBytes + 1);
	await expect(driver.publish([{ id: 'big', topic: 't', headers: {}, body }])).rejects.toThrow(
		/bytes, the limit is/
	);
});
