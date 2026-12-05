// #region tutorial-handlers
import type { HandlerContext, PayloadOutput } from 'broker-kit';
import type { orderPlaced, sendConfirmation } from './contracts.ts';

import { db } from './bus.ts';
import { mailer } from './mailer.ts';

export async function emailConfirmation(
	{ orderId, email }: PayloadOutput<typeof sendConfirmation>,
	ctx: HandlerContext
) {
	// The message id is the same on every retry: the provider sends the email once.
	await mailer.send(
		{ to: email, subject: `Your order ${orderId}`, idempotencyKey: ctx.id },
		{ signal: ctx.signal }
	);
}

export async function createInvoice({ orderId, total }: PayloadOutput<typeof orderPlaced>) {
	// A second delivery of the same order inserts nothing.
	await db.query(
		'INSERT INTO invoices (order_id, amount) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING',
		[orderId, total]
	);
}
// #endregion
