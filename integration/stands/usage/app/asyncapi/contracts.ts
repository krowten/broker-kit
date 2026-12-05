import { defineEvent, defineJob } from 'broker-kit';
import { z } from 'zod';

export const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), template: z.string() }),
	description: 'Send a transactional email'
});

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), total: z.number() }),
	description: 'A customer placed an order'
});
