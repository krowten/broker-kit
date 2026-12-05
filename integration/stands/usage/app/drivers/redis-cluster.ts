// The Redis Streams driver page: the Redis Cluster setup, with the timeouts of "Dead connections"
// for every node, against a real three-node cluster.
import assert from 'node:assert/strict';

import { exercise } from './exercise.ts';

// #region redis-cluster
import { createCluster } from 'redis';
import { redis } from 'broker-kit/redis';

const cluster = createCluster({
	rootNodes: [{ url: 'redis://localhost:7001' }],
	// Every node connection takes these, the ones the driver opens with duplicate() included.
	defaults: {
		pingInterval: 5_000,
		socket: {
			socketTimeout: 15_000,
			reconnectStrategy: (retries) => Math.min(2 ** retries * 50, 2_000)
		}
	}
});
cluster.on('error', (error) => console.error(error));
await cluster.connect();

const driver = redis({ client: cluster });
// #endregion

// The node connections the driver duplicates carry the defaults.
const node = await cluster.getNodeClientForKey('{usage}:stream');
assert.equal(node.duplicate().options?.pingInterval, 5_000);

await exercise(driver, 'redis-cluster');
await cluster.close();
console.log('redis-cluster: ok');
