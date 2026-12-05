// The orders service's deploy step: it creates its own topology on every broker and writes one
// AsyncAPI document per broker into /contract, where the Python and Go services read their
// exchanges, queues, subjects, streams and keys from. Runs before any other service starts.
import { createDrivers } from './drivers.ts';
import {
	invoiceCreated,
	orderPlaced,
	paymentCaptured,
	sendEmail,
	shipmentCreated
} from './contracts.ts';

const drivers = await createDrivers();

// #region interop-ts-ensure
// What `bus.publish` and `bus.subscribe` would create on first use, created up front: the topic the
// orders service publishes (a NATS consumer can only be added to a stream that exists) and the
// groups it reads its replies with, so that no reply sent before the service runs is lost.
for (const driver of Object.values(drivers)) {
	await driver.ensure({
		topics: [
			{ name: orderPlaced.topic, groups: [] },
			...[shipmentCreated, invoiceCreated, paymentCaptured].map((c) => ({
				name: c.topic,
				groups: ['orders']
			})),
			{ name: sendEmail.topic, groups: ['default'] }
		]
	});
}
// #endregion

// #region interop-ts-asyncapi
import { writeFile } from 'node:fs/promises';

import { generateAsyncApi } from 'broker-kit/asyncapi';

const hosts: Record<string, string> = {
	rabbitmq: 'rabbitmq:5672',
	nats: 'nats:4222',
	redis: 'redis:6379',
	postgres: 'postgres:5432'
};

for (const [broker, driver] of Object.entries(drivers)) {
	const document = await generateAsyncApi({
		driver,
		info: { title: 'Shop', version: '1.0.0' },
		servers: { [broker]: { host: hosts[broker]! } },
		contracts: [orderPlaced, shipmentCreated, invoiceCreated, paymentCaptured, sendEmail],
		// Every group of the system, the other services' too: the document gives each its names.
		consumes: [
			...['shipping', 'billing', 'payments'].map((group) => ({ contract: orderPlaced, group })),
			...[shipmentCreated, invoiceCreated, paymentCaptured].map((contract) => ({
				contract,
				group: 'orders'
			}))
		]
	});
	await writeFile(`/contract/${broker}.json`, JSON.stringify(document, null, 2));
}
// #endregion

console.log('contract written');
process.exit(0);
