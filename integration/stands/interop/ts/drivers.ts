// The orders service's drivers, one per broker. The stand runs every broker in its own container;
// the hosts come from the environment.
// #region interop-ts-drivers
import rhea from 'rhea';
import { connect } from '@nats-io/transport-node';
import { Pool } from 'pg';
import { createClient } from 'redis';
import { nats } from 'broker-kit/nats';
import { postgres } from 'broker-kit/postgres';
import { rabbitmq } from 'broker-kit/rabbitmq';
import { redis } from 'broker-kit/redis';

const {
	RABBITMQ_HOST = 'localhost',
	NATS_URL = 'nats://localhost:4222',
	REDIS_URL = 'redis://localhost:6379',
	DATABASE_URL = 'postgres://broker_kit:broker_kit@localhost:5432/broker_kit'
} = process.env;

export const openRabbitmq = () =>
	rhea.connect({ host: RABBITMQ_HOST, port: 5672, username: 'broker_kit', password: 'broker_kit' });

export async function createDrivers() {
	const client = createClient({ url: REDIS_URL });
	client.on('error', (error) => console.error(error));
	await client.connect();
	return {
		rabbitmq: rabbitmq({ connect: openRabbitmq }),
		nats: nats({ connection: await connect({ servers: NATS_URL }) }),
		redis: redis({ client }),
		postgres: postgres({ pool: new Pool({ connectionString: DATABASE_URL }) })
	};
}
// #endregion
