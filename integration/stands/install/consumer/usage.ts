// Type-checked only, never run: every subpath used the way the docs show, with the real clients.

import type { Driver } from 'broker-kit';

import { connect as connectNats } from '@nats-io/transport-node';
import { createBus, defineEvent, defineJob, NonRetryableError } from 'broker-kit';
import { generateAsyncApi } from 'broker-kit/asyncapi';
import { conformanceScenarios } from 'broker-kit/conformance';
import { memory } from 'broker-kit/memory';
import { nats } from 'broker-kit/nats';
import { postgres } from 'broker-kit/postgres';
import { rabbitmq } from 'broker-kit/rabbitmq';
import { redis } from 'broker-kit/redis';
import { Pool } from 'pg';
import { createClient } from 'redis';
import rhea from 'rhea';
import { z } from 'zod';

const redisClient = createClient({ url: 'redis://localhost:6379' });
await redisClient.connect();

const drivers: Driver[] = [
	memory(),
	postgres({ pool: new Pool({ connectionString: 'postgres://localhost/app' }) }),
	rabbitmq({ connect: () => rhea.connect({ host: 'localhost', port: 5672 }) }),
	nats({ connection: await connectNats({ servers: 'nats://localhost:4222' }) }),
	redis({ client: redisClient })
];

const sendEmail = defineJob({ name: 'email.send', schema: z.object({ to: z.email() }) });
const orderPlaced = defineEvent({ type: 'order.placed', schema: z.object({ id: z.string() }) });

const bus = createBus({ driver: drivers[0]!, source: 'install-stand' });

bus.work(sendEmail, async (payload, ctx) => {
	const to: string = payload.to;
	if (ctx.attempt > 3) throw new NonRetryableError(`giving up on ${to}`);
});
bus.subscribe(orderPlaced, 'billing', (payload) => {
	const id: string = payload.id;
	return void id;
});

await bus.enqueue(sendEmail, { to: 'ada@example.com' }, { delayMs: 1000 });
await bus.publish(orderPlaced, { id: 'o-1' });
// @ts-expect-error the payload is checked against the contract's schema
await bus.enqueue(sendEmail, { to: 1 });

generateAsyncApi({
	info: { title: 'install-stand', version: '1.0.0' },
	contracts: [sendEmail, orderPlaced],
	consumes: [{ contract: orderPlaced, group: 'billing' }]
});

for (const scenario of await conformanceScenarios({ createDriver: () => memory() })) {
	if (!scenario.skip) await scenario.run();
}
