---
description: Make handlers safe to run twice - unique keys, the message id as a provider's idempotency key, and dedup keys against double sends.
---

# Idempotent handlers

Every driver delivers at least once: a worker that crashes after the work but before the
acknowledgement, a lost connection, or a lease that runs out all lead to a second delivery of the
same message (see [Concepts](../guides/concepts.md#at-least-once-delivery)). A handler that does
the same thing twice must not do harm twice.

## Write with a unique key

When the handler writes to a database, let a unique key turn the second write into nothing:

<!-- snippet: integration/stands/usage/app/recipes/idempotency.ts#idempotency-unique-key -->

```ts
bus.subscribe(orderPlaced, 'billing', async ({ orderId, total }) => {
	// A second delivery of the same order inserts nothing.
	await db.query(
		'INSERT INTO invoices (order_id, amount) VALUES ($1, $2) ON CONFLICT (order_id) DO NOTHING',
		[orderId, total]
	);
});
```

Pick a key from the business data (the order id), not a counter, so that the same order published
twice by mistake is caught too.

## Pass an idempotency key to the other side

When the handler calls a service that accepts an idempotency key, such as a payment provider, pass
one built from the business data. The message id (`ctx.id`) would cover deliveries and retries,
which keep it, but not a dead letter sent back with `requeue`, which goes out with a new id:

<!-- snippet: integration/stands/usage/app/recipes/idempotency.ts#idempotency-provider-key -->

```ts
bus.work(chargeCard, async ({ orderId, amount }) => {
	// The same for every delivery, every retry, and a requeue of this order's charge.
	await payments.charge(amount, { idempotencyKey: `charge:${orderId}` });
});
```

For a side effect with no such key, such as an email, record what was done in your database,
keyed the same way, and check it first. The window for a duplicate is then the moment between the
side effect and the record.

## Drop a second send

A `dedupKey` drops a second message with the same key on the same topic within the driver's dedup
window, before it reaches any handler:

<!-- snippet: integration/stands/usage/app/recipes/idempotency.ts#idempotency-dedup-key -->

```ts
// A double-clicked "pay" button: the second job within the dedup window is dropped.
await bus.enqueue(chargeCard, { orderId: 'o-1', amount: 42 }, { dedupKey: 'charge:o-1' });
await bus.enqueue(chargeCard, { orderId: 'o-1', amount: 42 }, { dedupKey: 'charge:o-1' });
```

This guards the producer side (a retried HTTP request, a double click), not redeliveries: a
redelivered message is the same message, and only an idempotent handler copes with it. RabbitMQ
does not deduplicate; there, `dedupKey` throws and the handler has to be idempotent on its own.
The window per driver is in [Periodic jobs](./periodic-jobs.md#the-dedup-window).
