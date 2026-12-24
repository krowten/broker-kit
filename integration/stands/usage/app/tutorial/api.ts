// #region tutorial-api
import { ValidationError } from 'broker-kit';
import { publishIn } from 'broker-kit/postgres';
import { Hono } from 'hono';

import { bus, db } from './bus.ts';
import { orderPlaced, sendConfirmation } from './contracts.ts';

export const app = new Hono();

app.post('/orders', async (c) => {
	const { email, total } = await c.req.json<{ email: string; total: number }>();
	const orderId = crypto.randomUUID();
	try {
		// Validated here, before anything is written.
		const messages = [
			await bus.prepare(sendConfirmation, { orderId, email }),
			await bus.prepare(orderPlaced, { orderId, email, total })
		];
		const client = await db.connect();
		try {
			await client.query('BEGIN');
			await client.query('INSERT INTO orders (id, email, total) VALUES ($1, $2, $3)', [
				orderId,
				email,
				total
			]);
			// Stored in the same transaction: no order without its email, no email without its order.
			await publishIn(client, messages);
			await client.query('COMMIT');
			client.release();
		} catch (error) {
			// Closes the connection, which rolls back: it may be broken, or lead to a server gone read-only.
			client.release(true);
			throw error;
		}
	} catch (error) {
		if (error instanceof ValidationError) {
			return c.json({ errors: error.issues.map((issue) => issue.message) }, 400);
		}
		throw error;
	}
	return c.json({ orderId }, 201);
});

app.get('/health', (c) => c.text('ok'));
// #endregion
