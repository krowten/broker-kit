---
description: Publish events and subscribe to them from several services, each with its own consumer group.
---

# Events

An event says that something happened: an order was placed, a user signed up. Several services can
react to it, and each one gets its own copy.

`publish` and `subscribe` are typed in the [API reference](../api/broker-kit.md#bus).

## Defining an event

<!-- snippet: integration/stands/usage/app/events.ts#events-define -->

```ts
import { defineEvent } from 'broker-kit';

export const orderPlaced = defineEvent({
	type: 'order.placed',
	schema: z.object({ orderId: z.string(), total: z.number() }),
	description: 'A customer placed an order'
});
```

`type` is the CloudEvents type and the topic. The naming rules and the schema work as for
[jobs](./jobs.md).

## Publishing

<!-- snippet: integration/stands/usage/app/events.ts#events-publish -->

```ts
await bus.publish(orderPlaced, { orderId: 'o-42', total: 99.5 }, { subject: 'o-42' });
```

The options are the same as for `enqueue`: `delayMs`, `at`, `dedupKey`, `subject`.

## Subscribing

A subscriber names its consumer group (lowercase letters, digits, `_` and `-`, no dots):

<!-- snippet: integration/stands/usage/app/events.ts#events-subscribe -->

```ts
const billing = bus.subscribe(orderPlaced, 'billing', async (event, ctx) => {
	await invoices.create(event.orderId);
});

const mail = bus.subscribe(orderPlaced, 'mail', async (event) => {
	await mailer.orderConfirmation(event.orderId);
});
```

- **Every group gets every event.** `billing` and `mail` each receive `o-42` once.
- **Within a group, one consumer handles it.** Run the billing service on five machines with the
  group `billing` and the event is handled once, by one of them.
- **A group receives events published after it was created.** Publishing declares the topic but
  no group, so an event published before any subscriber of a group started is not delivered to
  that group. `await billing.ready` resolves once the group exists and the subscriber is
  reading.

Group names follow the topic naming rules, without dots. `dlq` is reserved for dead-letter topics.

Subscribers take the same options as workers (`concurrency`, `maxAttempts`, `backoff`,
`timeoutMs`, `leaseMs`), and retries and dead letters are kept per group: a failing billing
handler retries in `billing` only, `mail` is not affected.

`await bus.stats(orderPlaced, 'billing')` returns the counters of one group.
