---
description: Alert on dead letters and growing backlogs with queue stats, and where the OpenTelemetry metrics fit in.
---

# Monitoring and alerts

Two things need a human: dead letters, which nothing retries any more, and a backlog that keeps
growing because workers cannot keep up. Both are queue counters:

<!-- snippet: integration/stands/usage/app/recipes/monitoring.ts#monitoring-check -->

```ts
const BACKLOG_LIMIT = 1_000;

async function checkQueues() {
	const queue = await bus.stats(sendEmail);
	const dead = await bus.deadLetters(sendEmail).stats();
	// A letter that a dead-letter consumer is retrying counts as in flight or delayed.
	const letters = dead.waiting + (dead.inFlight ?? 0) + (dead.delayed ?? 0);
	if (letters > 0) await pager.send(`email.send dead letters: ${letters}`);
	if (queue.waiting > BACKLOG_LIMIT) await pager.send(`email.send waiting: ${queue.waiting}`);
}

const monitor = setInterval(() => void checkQueues().catch(console.error), 60_000);
```

- `bus.stats(contract, group)` counts one group's queue: `waiting` on every driver, `inFlight`
  and `delayed` on all but RabbitMQ (see [Drivers](../drivers/overview.md#capabilities)).
- `bus.deadLetters(contract, group).stats()` counts its dead-letter topic.
- Run the check in one place, a worker or a scheduled job, not in every replica, or every alert
  arrives once per replica. The [periodic job](./periodic-jobs.md) recipe runs it once per period.

For dashboards, the OpenTelemetry metrics count messages sent and consumed and measure handler
durations, with `error.type` on failures, and need no polling: see
[OpenTelemetry](../guides/opentelemetry.md#metrics). Alert on a rising failure rate there, and on
the dead-letter count here. The broker's own monitoring (RabbitMQ management, NATS `/jsz`,
`pg_stat_*`) sees the same queues by the names in [AsyncAPI](../guides/asyncapi.md#broker-addresses-and-bindings).
