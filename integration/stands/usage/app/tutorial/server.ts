// #region tutorial-server
import { serve } from '@hono/node-server';

import { app } from './api.ts';
import { shutdown } from './bus.ts';

const { PORT = '3000' } = process.env;

const server = serve({ fetch: app.fetch, port: Number(PORT) }, ({ port }) =>
	console.log(`api listening on ${port}`)
);

process.once('SIGTERM', () => {
	// Stop taking requests, let the ones in progress finish, then close the bus and the pool.
	server.close(() => void shutdown());
});
// #endregion
