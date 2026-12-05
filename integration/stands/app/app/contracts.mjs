// The shop's message contracts, shared by every service (in a real codebase, a package of its own).
// The library is imported by the name run.ts read from the tarball, so a rename needs no edit here.
import { z } from 'zod';

const { PKG } = process.env;
if (!PKG) throw new Error('PKG (the package name) is not set');
const { defineEvent, defineJob } = await import(PKG);

export const orderEmail = defineJob({
	name: 'order.confirmation-email',
	schema: z.object({ orderId: z.string(), email: z.email() }),
	description: 'Send the order confirmation to the customer'
});

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), email: z.email(), total: z.number().positive() }),
	description: 'A customer placed an order'
});

/** The body of `POST /orders`. The id comes from the client, so a retried request repeats it. */
export const orderInput = z.object({
	id: z.string().regex(/^[a-z]+-\d+$/),
	email: z.email(),
	total: z.number().positive()
});
