// The "Writing a driver" guide: the conformance suite wired into Node's test runner, on the
// in-memory driver.
// #region conformance-node-test
import { test } from 'node:test';

import { conformanceScenarios } from 'broker-kit/conformance';
import { createMemoryServer, memory } from 'broker-kit/memory';

// The in-memory driver stands in for yours. Every driver the suite creates must reach the same
// broker: these share one in-process server. Instances of an in-process driver of your own share
// whatever object holds its state; a networked driver opens a new client to the same server.
const server = createMemoryServer();

for (const s of await conformanceScenarios({ createDriver: () => memory({ server }) })) {
	test(s.name, { skip: s.skip ?? false, timeout: 30_000 }, s.run);
}
// #endregion
