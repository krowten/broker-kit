// The AsyncAPI guide: the document written to a file, what it contains, and the overrides.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

import { jetstreamManager } from '@nats-io/jetstream';
import { defineEvent } from 'broker-kit';

// #region asyncapi-generate
import { writeFile } from 'node:fs/promises';

import { generateAsyncApi } from 'broker-kit/asyncapi';

import { orderPlaced, sendEmail } from './contracts.ts';

const document = generateAsyncApi({
	info: { title: 'Shop', version: '1.0.0' },
	servers: { main: { host: 'localhost:5432', protocol: 'postgres' } },
	contracts: [sendEmail, orderPlaced],
	// The event groups this service owns.
	consumes: [{ contract: orderPlaced, group: 'billing' }]
});

await writeFile('asyncapi.json', JSON.stringify(document, null, 2));
// #endregion

const written = JSON.parse(await readFile('asyncapi.json', 'utf8'));
assert.deepEqual(written, JSON.parse(JSON.stringify(document)));
assert.equal(written.asyncapi, '3.0.0');
assert.deepEqual(written.info, { title: 'Shop', version: '1.0.0' });

// One channel per contract with the topic as its address, plus a dead-letter channel per group.
const addresses = Object.values<{ address: string }>(written.channels).map((c) => c.address);
assert.deepEqual(addresses.toSorted(), [
	'email.send',
	'email.send.default.dlq',
	'order.placed',
	'order.placed.billing.dlq'
]);

// A job gets send and receive; an event gets send, and receive only for the listed groups.
const operations = Object.values<{ action: string; channel: { $ref: string } }>(written.operations);
const actions = (topic: string) =>
	operations
		.filter((op) => written.channels[op.channel.$ref.split('/').pop()!].address === topic)
		.map((op) => op.action)
		.sort();
assert.deepEqual(actions('email.send'), ['receive', 'send']);
assert.deepEqual(actions('order.placed'), ['receive', 'send']);

// The message: payload JSON Schema, description, content type, the CloudEvents headers, and the
// one a requeued dead letter carries.
const message = written.components.messages['email.send'];
assert.equal(message.contentType, 'application/json');
assert.equal(message.description, 'Send a transactional email');
assert.deepEqual(message.payload.required.toSorted(), ['template', 'to']);
assert.deepEqual(Object.keys(message.headers.properties).toSorted(), [
	'bk-requeued-from',
	'ce-id',
	'ce-source',
	'ce-specversion',
	'ce-subject',
	'ce-time',
	'ce-type',
	'content-type',
	'traceparent',
	'tracestate'
]);

// Overrides: a hand-written JSON Schema in place of the contract's own.
const legacyEvent = defineEvent({
	type: 'legacy.event',
	schema: {
		'~standard': { version: 1, vendor: 'legacy', validate: (value: unknown) => ({ value }) }
	}
});
// #region asyncapi-override
generateAsyncApi({
	info: { title: 'Shop', version: '1.0.0' },
	contracts: [{ contract: legacyEvent, jsonSchema: { type: 'object', required: ['id'] } }]
});
// #endregion

// Without an override, a schema that cannot describe itself makes the generator name the contract.
assert.throws(
	() => generateAsyncApi({ info: { title: 'Shop', version: '1.0.0' }, contracts: [legacyEvent] }),
	/legacy\.event/
);

// With a driver: the broker addresses, bindings and groups, from the driver's own naming.
// #region asyncapi-driver
import { connect } from '@nats-io/transport-node';
import { nats } from 'broker-kit/nats';

const connection = await connect({ servers: 'nats://localhost:4222' });

// The driver only names things here: nothing is created on the server.
const described = await generateAsyncApi({
	driver: nats({ connection }),
	info: { title: 'Shop', version: '1.0.0' },
	servers: { main: { host: 'localhost:4222' } },
	contracts: [sendEmail, orderPlaced],
	consumes: [{ contract: orderPlaced, group: 'billing' }]
});

await writeFile('asyncapi.json', JSON.stringify(described, null, 2));
await connection.close();
// #endregion

const doc = described as any;
assert.deepEqual(doc.servers.main, { host: 'localhost:4222', protocol: 'nats' });
assert.deepEqual(
	{ ...doc.channels['order.placed'], messages: undefined },
	{ address: 'bk.order_pplaced', 'x-nats-stream': 'bk_order_pplaced', messages: undefined }
);
assert.equal(doc.channels['order.placed.billing.dlq'].address, 'bk.order_pplaced_pbilling_pdlq');
assert.deepEqual(doc.operations['order.placed.billing.receive']['x-nats-consumer'], {
	name: 'billing',
	filterSubjects: ['bk.order_pplaced', 'bk.order_pplaced.g.billing']
});
assert.equal(doc.operations['email.send.default.receive']['x-nats-consumer'].name, 'default');
// The header schema uses the names NATS carries: the content type is `ce-datacontenttype`.
const natsHeaders = doc.components.messages['order.placed'].headers;
assert.ok(natsHeaders.required.includes('ce-datacontenttype'));
assert.ok(!('content-type' in natsHeaders.properties));
// Describing created nothing on the server.
const check = await connect({ servers: 'nats://localhost:4222' });
const jsm = await jetstreamManager(check);
const streams: string[] = [];
for await (const name of jsm.streams.names()) streams.push(name);
assert.ok(!streams.includes('bk_order_pplaced'));
await check.close();
console.log('asyncapi: ok');
