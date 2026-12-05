// The "Writing a driver" guide: the conformance suite against a real broker, with the Redis driver
// standing in for the driver under test. The process must exit by itself when the suite is done.
// #region conformance-real-broker
import { after, test } from 'node:test';

import { conformanceScenarios } from 'broker-kit/conformance';
import { redis } from 'broker-kit/redis';
import { createClient } from 'redis';

// A new client for every driver: the suite uses several to stand for separate processes.
// driver.close() leaves a client it was given open, so the run closes them at the end;
// without that, the open sockets keep the process alive after the last test.
const clients: Array<{ close(): Promise<unknown> }> = [];
async function createDriver() {
	const client = createClient({ url: 'redis://localhost:6379' });
	client.on('error', () => {});
	clients.push(client);
	await client.connect();
	return redis({ client, prefix: 'conformance' });
}
after(() => Promise.all(clients.map((client) => client.close())));

for (const s of await conformanceScenarios({ createDriver })) {
	test(s.name, { skip: s.skip ?? false, timeout: 30_000 }, s.run);
}
// #endregion
