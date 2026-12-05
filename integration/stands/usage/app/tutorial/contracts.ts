// #region tutorial-contracts
import { defineEvent, defineJob } from 'broker-kit';
import { z } from 'zod';

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), email: z.email(), total: z.number().positive() }),
	description: 'A customer placed an order'
});

export const sendConfirmation = defineJob({
	name: 'order.confirmation',
	schema: z.object({ orderId: z.string(), email: z.email() }),
	description: 'Email the order confirmation'
});
// #endregion
