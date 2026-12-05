// #region tutorial-bus
import { createBus } from 'broker-kit';
import { postgres } from 'broker-kit/postgres';
import pg from 'pg';

const { DATABASE_URL = 'postgres://localhost:5432/shop', SERVICE = 'shop' } = process.env;

export const db = new pg.Pool({
	connectionString: DATABASE_URL,
	max: 10,
	// Notice a dead connection instead of waiting on it forever.
	keepAlive: true,
	keepAliveInitialDelayMillis: 10_000,
	query_timeout: 30_000,
	connectionTimeoutMillis: 10_000
});
db.on('error', (error) => console.error('postgres pool:', error.message));

export const bus = createBus({ driver: postgres({ pool: db }), source: SERVICE });

/** Lets running handlers finish, then closes the connections. */
export async function shutdown() {
	await bus.close();
	await db.end();
}
// #endregion
