// #region interop-ts-contracts
import { defineEvent, defineJob } from 'broker-kit';
import { z } from 'zod';

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({
		orderId: z.string(),
		customer: z.string(),
		items: z.array(z.object({ sku: z.string(), quantity: z.number().int().positive() }))
	}),
	description: 'A customer placed an order'
});

// Published by the Python shipping services (pika, nats-py, redis-py).
export const shipmentCreated = defineEvent({
	type: 'shipment.created',
	schema: z.object({ orderId: z.string(), carrier: z.string(), trackingNumber: z.string() }),
	description: 'A parcel for an order was handed to a carrier'
});

// Published by the Python billing services (AMQP 1.0, and psycopg on PostgreSQL).
export const invoiceCreated = defineEvent({
	type: 'invoice.created',
	schema: z.object({ orderId: z.string(), amount: z.number().int(), currency: z.string() }),
	description: 'An invoice for an order was issued'
});

// Published by the Go payments service (RabbitMQ, NATS, Redis).
export const paymentCaptured = defineEvent({
	type: 'payment.captured',
	schema: z.object({ orderId: z.string(), amount: z.number().int(), currency: z.string() }),
	description: 'The payment for an order was captured'
});

// Enqueued by the Python billing service on PostgreSQL, with SQL.
export const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.string(), template: z.string() }),
	description: 'Send a transactional email'
});
// #endregion
