// The NATS JetStream driver page: the setup snippet against a real server.
import { exercise } from './exercise.ts';

// #region nats-setup
import { connect } from '@nats-io/transport-node';
import { nats } from 'broker-kit/nats';

const connection = await connect({ servers: 'nats://localhost:4222' });
const driver = nats({ connection });
// #endregion

await exercise(driver, 'nats');
await connection.close();

// The connection the page's "Dead connections" section asks for.
{
	// #region nats-connect-ping
	const connection = await connect({
		servers: 'nats://localhost:4222',
		// Ping every 10 s: after two unanswered pings a silent connection is dropped and reconnected.
		pingInterval: 10_000,
		maxPingOut: 2,
		// A worker keeps trying; the default gives up after 10 attempts.
		maxReconnectAttempts: -1
	});
	const driver = nats({ connection });
	// #endregion
	await exercise(driver, 'nats-ping');
	await connection.close();
}
console.log('nats: ok');
