/**
 * In-memory driver: the reference implementation of the driver contract. Nothing is persisted, so
 * it is meant for tests and local development. State lives in a `MemoryServer`; driver instances
 * that share one behave like separate processes connected to the same broker.
 *
 * @module broker-kit/memory
 */
import type {
	Capabilities,
	Delivery,
	Driver,
	Headers,
	QueueStats,
	Subscription,
	Topology
} from '../../driver.ts';

import { assertName, DEAD_LETTER_GROUP, deadLetterTopic } from '../../driver.ts';
import { assertDurationOption } from '../options.ts';
import { messageSize } from '../../message.ts';

type Entry = {
	id: string;
	headers: Headers;
	body: Uint8Array;
	/** Deliveries made so far; the next one gets `attempt + 1`. */
	attempt: number;
	/** When not leased: deliverable from this moment, epoch ms. */
	readyAt: number;
	/** Identity of the current delivery, null when not leased. A stale delivery never matches. */
	lease: object | null;
	leaseUntil: number;
};

type Group = { entries: Set<Entry>; waiters: Set<() => void> };

type Topic = { groups: Map<string, Group>; dedup: Map<string, number> };

/** Shared broker state. Opaque: pass it to several `memory({ server })` calls. */
export type MemoryServer = {
	/** @internal */
	readonly topics: Map<string, Topic>;
};

/** Options of `memory(...)`. */
export type MemoryOptions = {
	/** State to connect to. Default: a private server for this driver instance. */
	server?: MemoryServer;
	/** Deduplication window for `dedupKey`, ms. Default 60 000. */
	dedupWindowMs?: number;
};

// setTimeout overflows above this and fires at once.
const MAX_TIMER_MS = 2 ** 31 - 1;

/**
 * Creates broker state to share between several `memory({ server })` drivers, which then behave
 * like separate processes connected to one broker.
 */
export function createMemoryServer(): MemoryServer {
	return { topics: new Map() };
}

const isReady = (entry: Entry, now: number) =>
	entry.lease ? entry.leaseUntil <= now : entry.readyAt <= now;

const wake = (group: Group) => {
	for (const waiter of [...group.waiters]) waiter();
};

function enqueue(
	topic: Topic,
	id: string,
	headers: Headers,
	body: Uint8Array,
	readyAt: number,
	only?: string
) {
	const groups = only === undefined ? topic.groups.values() : [topic.groups.get(only)];
	for (const group of groups) {
		if (!group) continue;
		group.entries.add({ id, headers, body, attempt: 0, readyAt, lease: null, leaseUntil: 0 });
		wake(group);
	}
}

/**
 * Creates an in-memory driver for tests and local development. Nothing is persisted. Pass the
 * same `server` to several drivers to make them behave like processes sharing one broker.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/drivers/memory.ts#memory-setup -->
 * ```ts
 * import { createBus } from 'broker-kit';
 * import { memory } from 'broker-kit/memory';
 *
 * const bus = createBus({ driver: memory() });
 * ```
 */
export function memory(options: MemoryOptions = {}): Driver {
	const { server = createMemoryServer(), dedupWindowMs = 60_000 } = options;
	assertDurationOption('dedupWindowMs', dedupWindowMs);
	const capabilities: Capabilities = {
		maxDelayMs: Infinity,
		lease: { kind: 'timer', maxMs: Infinity, extend: true },
		dedup: { windowMs: dedupWindowMs },
		confirm: 'durable',
		maxMessageBytes: 64 * 1024 * 1024
	};
	/** Pending waits of this driver's consumers, so that `close` can end them and clear timers. */
	const waits = new Set<() => void>();
	let closed = false;

	const assertOpen = () => {
		if (closed) throw new Error('memory driver is closed');
	};

	const declare = (topicName: string, groupName?: string) => {
		let topic = server.topics.get(topicName);
		if (!topic) server.topics.set(topicName, (topic = { groups: new Map(), dedup: new Map() }));
		if (groupName !== undefined && !topic.groups.has(groupName)) {
			topic.groups.set(groupName, { entries: new Set(), waiters: new Set() });
		}
	};

	const wait = (group: Group, until: number) =>
		new Promise<void>((resolve) => {
			let timer: ReturnType<typeof setTimeout> | undefined;
			const done = () => {
				clearTimeout(timer);
				group.waiters.delete(done);
				waits.delete(done);
				resolve();
			};
			if (until < Infinity) {
				timer = setTimeout(done, Math.min(Math.max(until - Date.now(), 0), MAX_TIMER_MS));
			}
			group.waiters.add(done);
			waits.add(done);
		});

	async function* consume(sub: Subscription, signal: AbortSignal): AsyncGenerator<Delivery> {
		assertOpen();
		const group = server.topics.get(sub.topic)?.groups.get(sub.group);
		if (!group) {
			throw new Error(`Group "${sub.group}" of topic "${sub.topic}" does not exist: call ensure()`);
		}
		type Held = { entry: Entry; lease: object; settled: boolean };
		const held = new Set<Held>();

		const owns = (h: Held) => h.entry.lease === h.lease && h.entry.leaseUntil > Date.now();
		// Late or repeated settles land here too: they free the slot and change nothing else.
		const settle = (h: Held, action: (entry: Entry) => void) => {
			if (h.settled) return;
			h.settled = true;
			held.delete(h);
			// After close() the driver touches nothing, as a networked one that lost its connection.
			if (owns(h) && !closed) {
				h.entry.lease = null;
				action(h.entry);
			}
			wake(group);
		};
		const release = (entry: Entry) => {
			entry.readyAt = 0;
		};
		const onAbort = () => {
			for (const h of [...held]) settle(h, release);
			wake(group);
		};

		const deliver = (entry: Entry): Delivery => {
			const h: Held = { entry, lease: {}, settled: false };
			entry.lease = h.lease;
			entry.leaseUntil = Date.now() + sub.leaseMs;
			entry.attempt += 1;
			held.add(h);
			return {
				id: entry.id,
				headers: { ...entry.headers },
				body: entry.body.slice(),
				attempt: entry.attempt,
				ack: async () => settle(h, (e) => group.entries.delete(e)),
				retry: async (delayMs) =>
					settle(h, (e) => {
						e.readyAt = Date.now() + delayMs;
					}),
				deadLetter: async (headers) =>
					settle(h, (e) => {
						group.entries.delete(e);
						const dlq = server.topics.get(sub.deadLetterTopic);
						if (dlq) enqueue(dlq, e.id, { ...e.headers, ...headers }, e.body, 0);
					}),
				release: async () => settle(h, release),
				extend: async () => {
					if (h.settled || closed || !owns(h)) return;
					entry.leaseUntil = Date.now() + sub.leaseMs;
					wake(group);
				}
			};
		};

		signal.addEventListener('abort', onAbort, { once: true });
		try {
			while (!signal.aborted && !closed) {
				const now = Date.now();
				let until = Infinity;
				if (held.size < sub.maxInFlight) {
					// shortcut: linear scan per delivery, fine for tests; index by readyAt if queues get big.
					let ready: Entry | undefined;
					for (const entry of group.entries) {
						if (isReady(entry, now)) {
							ready = entry;
							break;
						}
						until = Math.min(until, entry.lease ? entry.leaseUntil : entry.readyAt);
					}
					if (ready) {
						yield deliver(ready);
						continue;
					}
				}
				await wait(group, until);
			}
		} finally {
			signal.removeEventListener('abort', onAbort);
		}
	}

	return {
		name: 'memory',
		capabilities,

		async ensure(topology: Topology) {
			assertOpen();
			for (const { name, groups } of topology.topics) {
				assertName('topic', name);
				declare(name);
				for (const group of groups) {
					assertName('group', group);
					declare(name, group);
					if (group !== DEAD_LETTER_GROUP) {
						declare(deadLetterTopic(name, group), DEAD_LETTER_GROUP);
					}
				}
			}
		},

		async publish(messages) {
			assertOpen();
			for (const message of messages) {
				assertName('topic', message.topic);
				const size = messageSize(message.headers, message.body);
				if (size > capabilities.maxMessageBytes) {
					throw new RangeError(
						`Message ${message.id} is ${size} bytes, the limit is ${capabilities.maxMessageBytes}`
					);
				}
			}
			const now = Date.now();
			for (const message of messages) {
				const topic = server.topics.get(message.topic);
				if (!topic) continue;
				if (message.dedupKey !== undefined) {
					// shortcut: sweeps every key on each keyed publish; use an expiry queue for heavy traffic.
					for (const [key, expiresAt] of topic.dedup) if (expiresAt <= now) topic.dedup.delete(key);
					if (topic.dedup.has(message.dedupKey)) continue;
					topic.dedup.set(message.dedupKey, now + dedupWindowMs);
				}
				enqueue(
					topic,
					message.id,
					{ ...message.headers },
					message.body.slice(),
					message.notBefore ?? 0,
					message.group
				);
			}
		},

		consume,

		async stats(topic: string, group: string): Promise<QueueStats> {
			const stats = { waiting: 0, inFlight: 0, delayed: 0 };
			const now = Date.now();
			for (const entry of server.topics.get(topic)?.groups.get(group)?.entries ?? []) {
				if (entry.lease && entry.leaseUntil > now) stats.inFlight++;
				else if (isReady(entry, now)) stats.waiting++;
				else stats.delayed++;
			}
			return stats;
		},

		async close() {
			closed = true;
			for (const done of [...waits]) done();
		}
	};
}
