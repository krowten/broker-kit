// The Redis Streams driver page: the setup snippet against a real server.
import assert from 'node:assert/strict';

import { createBus, defineJob } from 'broker-kit';
import { z } from 'zod';

import { exercise } from './exercise.ts';
import { structured } from './structured.ts';

// #region redis-setup
import { createClient } from 'redis';
import { redis } from 'broker-kit/redis';

const client = createClient({ url: 'redis://localhost:6379' });
client.on('error', (error) => console.error(error));
await client.connect();

const driver = redis({ client });
// #endregion

await exercise(driver, 'redis');
await client.close();

// The same setup with the timeouts the page's "Dead connections" section asks for.
{
	// #region redis-timeouts
	const client = createClient({
		url: 'redis://localhost:6379',
		pingInterval: 5_000,
		socket: {
			socketTimeout: 15_000,
			// The default strategy gives up for good after a socket timeout.
			reconnectStrategy: (retries) => Math.min(2 ** retries * 50, 2_000)
		}
	});
	// #endregion
	client.on('error', (error) => console.error(error));
	await client.connect();
	await exercise(redis({ client }), 'redis-timeouts');
	await client.close();
}
// The page's "Entry format" section: topic streams shared with a program that reads CloudEvents in
// structured mode, the whole event as JSON in one field.
{
	const client = createClient({ url: 'redis://localhost:6379' });
	client.on('error', (error) => console.error(error));
	await client.connect();
	// #region redis-entry-format-use
	const driver = redis({ client, entryFormat: structured });
	// #endregion
	await exercise(driver, 'redis-structured');

	// With no worker running the entry stays in the stream, where the other program would read it.
	const job = defineJob({
		name: 'usage.redis-structured.raw',
		schema: z.object({ n: z.number() })
	});
	// A new driver: closing the bus in exercise() closed the first one.
	const bus = createBus({
		driver: redis({ client, entryFormat: structured }),
		source: 'usage-redis-structured'
	});
	const { id } = await bus.enqueue(job, { n: 7 });
	const key = `bk:{${job.name}}:stream`;
	const entries = (await client.xRange(key, '-', '+')) ?? [];
	assert.deepEqual(
		entries.map((e) => Object.keys(e.message ?? {})),
		[['event']]
	);
	const event = JSON.parse(entries[0]?.message?.event ?? '{}');
	assert.equal(event.specversion, '1.0');
	assert.equal(event.id, id);
	assert.equal(event.type, job.name);
	assert.equal(event.datacontenttype, 'application/json');
	assert.deepEqual(JSON.parse(Buffer.from(event.data_base64, 'base64').toString()), { n: 7 });
	await bus.close();
	await client.del(key);
	await client.close();
}
console.log('redis: ok');
