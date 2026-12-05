---
description: Run a job every minute, hour or day on any number of replicas, once per period, without a cron daemon - a self-scheduling job with a dedup key per slot.
---

# Periodic jobs

broker-kit has no cron. A job that schedules its own next run does the same job, survives restarts
and runs once per period however many replicas of the service run it.

<!-- snippet: integration/stands/usage/app/recipes/periodic.ts#periodic-contract -->

```ts
const cleanup = defineJob({
	name: 'sessions.cleanup',
	schema: z.object({ slot: z.number().int() })
});
```

Every replica runs this at startup, with `PERIOD_MS` the period, `60_000` for a minute:

<!-- snippet: integration/stands/usage/app/recipes/periodic.ts#periodic-schedule -->

```ts
const nextSlot = (now: number) => (Math.floor(now / PERIOD_MS) + 1) * PERIOD_MS;
const schedule = (slot: number) =>
	bus.enqueue(cleanup, { slot }, { at: slot, dedupKey: `sessions.cleanup:${slot}` });

bus.work(cleanup, async ({ slot }) => {
	// Schedule the next run first, so a failing run does not end the chain. A slot run late (the
	// service was down) is followed by the next slot still ahead, not by the ones it missed.
	await schedule(Math.max(slot + PERIOD_MS, nextSlot(Date.now())));
	await sessions.deleteExpired(slot);
});

// On start: every replica asks for the next slot, the dedup key keeps one.
await schedule(nextSlot(Date.now()));
```

How it holds together:

- **Slots, not timers.** A run belongs to a slot, a multiple of the period. The job carries its slot
  and is delivered at that moment (`at`), so runs do not drift.
- **The dedup key keeps one run per slot.** Every replica that starts asks for the next slot, and
  the handler of each slot asks for the following one; all those requests carry the same key, so
  the driver keeps the first. The stand starts three replicas, one of them late, and checks that
  every slot ran once and none was skipped.
- **The chain does not break.** The next run is scheduled before the work, so a failing run is
  retried as usual while the next one is already waiting. If the process dies, the next run is
  still in the broker; if every replica was down for a while, the first one to start schedules the
  next slot again.
- **Missed slots are skipped, not caught up.** The slot that was due when every replica went down
  runs once, late, when one comes back; the chain then goes on from the next slot still ahead.

## The dedup window

The dedup window must be longer than the period: the requests for one slot arrive up to one period
apart. Twice the period leaves room for a slow run.

| Driver         | Default window | For a longer period                                                       |
| -------------- | -------------- | ------------------------------------------------------------------------- |
| PostgreSQL     | 24 hours       | `dedupWindowMs` on the driver and on `publishIn`                          |
| NATS JetStream | 2 minutes      | `dedupWindowMs`                                                           |
| Redis Streams  | 100 seconds    | `dedupWindowMs`                                                           |
| Memory         | 60 seconds     | `dedupWindowMs`                                                           |
| RabbitMQ       | none           | Not possible: RabbitMQ does not deduplicate, and `dedupKey` throws there. |

On RabbitMQ, or when the work must happen at a wall-clock time such as 03:00 in a time zone, let a
scheduler you already run (a Kubernetes CronJob, systemd timer, your cloud's scheduler) start a
small program that enqueues the job.

A job longer than the period still runs once per slot, but two slots may overlap. Use a lock (a
PostgreSQL advisory lock, for example) when they must not.
