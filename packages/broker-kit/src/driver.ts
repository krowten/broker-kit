/**
 * The driver contract: what a backend (PostgreSQL, RabbitMQ, NATS JetStream, Redis Streams, ...)
 * has to provide. A driver moves bytes and headers and keeps delivery state per group; envelopes,
 * validation, retry decisions, backoff and tracing belong to the core.
 *
 * Every rule below is checked by the conformance suite (`broker-kit/conformance`). Third-party
 * drivers depend on this module with `import type` only.
 */

/** Message headers. Names are lowercase ASCII; values are strings. */
export type Headers = Record<string, string>;

/** A message handed to `Driver.publish`. */
export type OutboundMessage = {
	/** Unique message id (the CloudEvents `id`). Also present in `headers['ce-id']`. */
	id: string;
	/** Topic to publish to. Validated by `assertName`. */
	topic: string;
	/** CloudEvents `ce-*` headers, trace context and any added by publish middleware. */
	headers: Headers;
	/** The payload as UTF-8 JSON. */
	body: Uint8Array;
	/** Do not deliver before this moment, Unix epoch milliseconds. Applies to every group. */
	notBefore?: number;
	/**
	 * Deduplication key. A second message with the same key on the same topic within
	 * `capabilities.dedup.windowMs` is dropped, also inside one `publish` batch. Ignored when
	 * `capabilities.dedup` is null.
	 */
	dedupKey?: string;
	/**
	 * Deliver to this group of the topic only, instead of every group. Used to send a dead letter
	 * back to the one group that failed it, like an SQS redrive or a MassTransit move from the error
	 * queue. A message for a group that does not exist is dropped. Not combined with `notBefore`.
	 */
	group?: string;
};

/** Topics and the groups that consume them. `ensure` creates whatever is missing. */
export type Topology = {
	/** Every topic with the groups that read it. */
	topics: Array<{ name: string; groups: string[] }>;
};

/** One consumer of one group. */
export type Subscription = {
	/** Topic to read. */
	topic: string;
	/** Group to read as; consumers of one group share its messages. */
	group: string;
	/**
	 * Never hold more than this many unsettled deliveries at once. A delivery keeps its slot until
	 * it is settled (even late, after its lease expired) or the signal aborts.
	 */
	maxInFlight: number;
	/**
	 * How long a delivery may stay unsettled before the backend hands it to another consumer of the
	 * same group. Drivers with `lease.kind === 'connection'` cannot enforce it and ignore it.
	 */
	leaseMs: number;
	/**
	 * Set for a reader that joins a group for a moment (`requeue`): it must not shorten the leases
	 * of the group's other consumers. Matters where one lease covers the whole group: such a driver
	 * reads with the lease the group's last consumer without this flag asked for, and with `leaseMs`
	 * or the group's initial lease when there was none. Where each delivery has a lease of its own,
	 * there is nothing to do.
	 */
	keepGroupLease?: boolean;
	/**
	 * Where `Delivery.deadLetter` moves messages. Computed by the core with `deadLetterTopic`.
	 * When the subscription reads a dead-letter topic itself, this is that same topic and the core
	 * never calls `deadLetter`.
	 */
	deadLetterTopic: string;
};

/**
 * A message delivered to one group. Exactly one settle method is called per delivery: `ack`,
 * `retry`, `deadLetter` or `release`. Calling a second one is a no-op.
 *
 * A settle call after the lease expired must not throw. If the message was redelivered
 * meanwhile, the call must not affect the new copy; if it was not, the driver may either apply
 * the call or ignore it. A settle call after `Driver.close()` is ignored and does not throw.
 */
export type Delivery = {
	/** The message id given to `publish`. */
	id: string;
	/** Exactly the headers given to `publish` (plus the ones added by `deadLetter`, in a DLQ). */
	headers: Headers;
	/** Exactly the body given to `publish`. */
	body: Uint8Array;
	/**
	 * 1 for the first delivery of this message to this group, +1 for every later delivery to the
	 * same group, whatever the reason: `retry`, `release`, an expired lease, a crashed consumer.
	 * A message moved to a dead-letter topic starts again at 1 there.
	 */
	attempt: number;
	/** Done: the group will not see this message again. */
	ack(): Promise<void>;
	/**
	 * Deliver this message to the same group again, not before `delayMs` from now, with
	 * `attempt + 1`. Other groups are not affected. A pending retry does not count towards
	 * `maxInFlight` and survives consumer restarts.
	 */
	retry(delayMs: number): Promise<void>;
	/**
	 * Move the message to `subscription.deadLetterTopic` with the original body and headers plus
	 * `headers` (on a name clash the added header wins), and remove it from this group.
	 */
	deadLetter(headers: Headers): Promise<void>;
	/** Give the message back to the group right away, with `attempt + 1`. Used on shutdown. */
	release(): Promise<void>;
	/**
	 * Restart the lease. Present only when `capabilities.lease.extend` is true. After a settle call
	 * or once the lease is lost it does nothing and does not throw.
	 */
	extend?(): Promise<void>;
};

/**
 * What a driver's backend can do. The core reads it at startup and refuses options a driver cannot
 * honour, such as a retry delay above `maxDelayMs`, instead of ignoring them.
 */
export type Capabilities = {
	/**
	 * Longest `notBefore` / `retry` delay the driver honours. `Infinity` when unbounded. The core
	 * never asks for more; a driver may throw if it does.
	 */
	maxDelayMs: number;
	lease: {
		/**
		 * `timer`: an unsettled delivery is redelivered after `leaseMs`.
		 * `connection`: it is redelivered when the consumer's connection or channel goes away.
		 */
		kind: 'timer' | 'connection';
		/** Longest `leaseMs` the backend accepts. */
		maxMs: number;
		/** Whether a lease can be restarted while a handler runs (`Delivery.extend`). */
		extend: boolean;
	};
	/** Deduplication window for `dedupKey`, or null when the driver does not deduplicate. */
	dedup: {
		/** How long a `dedupKey` is remembered, ms. */
		windowMs: number;
	} | null;
	/**
	 * `durable`: `publish` resolves after the backend persisted (and replicated, if configured) the
	 * message. `accepted`: after the backend accepted it, persistence is asynchronous.
	 */
	confirm: 'durable' | 'accepted';
	/**
	 * Largest message the backend accepts, counting the body and every header name and value as
	 * UTF-8. The core rejects a bigger message before `publish`, whether or not the backend itself
	 * counts headers (NATS, SQS and RabbitMQ over AMQP 1.0 do), so the limit holds the same on every
	 * driver.
	 */
	maxMessageBytes: number;
};

/**
 * Queue counters for one group. `waiting` is required; a driver leaves out a counter its backend
 * cannot report reliably rather than guessing (RabbitMQ's management node over AMQP reports ready
 * messages only).
 */
export type QueueStats = {
	/** Ready to be delivered now. */
	waiting: number;
	/**
	 * Delivered and not settled yet. May include deliveries whose lease expired but that nobody has
	 * taken again yet.
	 */
	inFlight?: number;
	/**
	 * Waiting for `notBefore` or a retry delay. Each driver page says what it counts: NATS counts
	 * scheduled messages only, not delayed retries.
	 */
	delayed?: number;
};

/** AsyncAPI specification extensions: fields whose names start with `x-`. */
export type Extensions = { [name: `x-${string}`]: unknown };

/** Bindings and specification extensions of one AsyncAPI object, merged into it as they are. */
export type AsyncApiFields = {
	/** AsyncAPI bindings by protocol, for example `{ amqp: { ... } }`. */
	bindings?: Record<string, unknown>;
} & Extensions;

/** Where a topic, and one of its groups, live on the backend, in AsyncAPI 3.0 terms. */
export type ChannelDescription = {
	/** The AsyncAPI server `protocol`: `amqp`, `nats`, `redis`, `postgres`... */
	protocol: string;
	/** The AsyncAPI server `protocolVersion`, when the protocol has versions. */
	protocolVersion?: string;
	/** Where `publish` writes a message of the topic: the channel's `address`. */
	address: string;
	/** Bindings and extensions of the topic's channel. */
	channel?: AsyncApiFields;
	/** Only with a group: bindings and extensions of that group's `receive` operation. */
	receive?: AsyncApiFields;
	/**
	 * The name a header travels under on this backend, given the library's name (`ce-id`,
	 * `content-type`, `bk-dead-letter-reason`...); `null` when it is not a header there (RabbitMQ
	 * sends `content-type` as the AMQP property). Without it, headers keep the library's names.
	 */
	headerName?: (name: string) => string | null;
};

/**
 * A backend for the bus. The built-in ones come from `broker-kit/memory`, `/postgres`,
 * `/rabbitmq`, `/nats` and `/redis`; to write another, see the conformance suite.
 */
export type Driver = {
	/** Short backend name for logs and telemetry (`messaging.system`): `postgresql`, `rabbitmq`... */
	readonly name: string;
	/** What the backend supports; see `Capabilities`. */
	readonly capabilities: Capabilities;
	/**
	 * Create topics, groups and, for every group except `DEAD_LETTER_GROUP`, its dead-letter topic
	 * with the `DEAD_LETTER_GROUP` group. Idempotent and safe to run concurrently. The core calls it
	 * before `publish` and `consume` for every topic and group it uses; `consume` on a group that
	 * was never ensured may throw.
	 */
	ensure(topology: Topology): Promise<void>;
	/**
	 * Resolves once the backend confirmed every message (see `capabilities.confirm`). Each message
	 * reaches every group of its topic that existed when it was published (or only `message.group`),
	 * and no group created after its publication. For a message with `notBefore`, whether a group
	 * created between publication and delivery time gets it is unspecified: NATS hands it to groups
	 * that exist when it fires. A batch is not atomic unless the driver documents it.
	 */
	publish(messages: OutboundMessage[]): Promise<void>;
	/**
	 * Deliveries for one group. When `signal` aborts, the iterator finishes and every delivery that
	 * is still unsettled is released back to the group.
	 */
	consume(subscription: Subscription, signal: AbortSignal): AsyncIterable<Delivery>;
	/** Queue counters for one group. Optional. */
	stats?(topic: string, group: string): Promise<QueueStats>;
	/**
	 * Where a topic, and with `group` one of its groups, live on the backend: the exchange, queue,
	 * subject, stream or key a service without broker-kit uses. Optional and descriptive: it talks
	 * to no broker, needs no `ensure`, and must come from the same naming functions `publish` and
	 * `consume` use, so the address is exactly where `publish` writes. `generateAsyncApi` calls it.
	 */
	describe?(topic: string, group?: string): Promise<ChannelDescription>;
	/**
	 * Stop and close what the driver opened itself; clients passed in by the user stay open. Open
	 * `consume` iterators finish. Unsettled deliveries are NOT released: they come back the way a
	 * crashed consumer's would (lease expiry or connection loss). Graceful shutdown is abort first,
	 * then close.
	 */
	close(): Promise<void>;
};

// Up to 205 characters: a dead-letter topic name is `<topic>.<group>.dlq`, with a topic and a group
// of at most 100 each. Contracts keep their own topics to 100 (`defineJob`, `defineEvent`).
const NAME = /^[a-z0-9][a-z0-9._-]{0,204}$/;
// Without dots in group names a dead-letter topic name parses back to one topic and one group:
// `a.b` + `c` and `a` + `b.c` would both give `a.b.c.dlq`. NATS consumer and SQS queue names
// forbid dots too.
const GROUP = /^[a-z0-9][a-z0-9_-]{0,99}$/;

/**
 * Topic names: lowercase letters, digits, `.`, `_`, `-`; group names the same without `.`. Both
 * start with a letter or digit. A group has at most 100 characters; a topic at most 205, which
 * leaves room for dead-letter topics (`<topic>.<group>.dlq`) while the names a contract can declare
 * stay at 100. Every name stays under RabbitMQ's 255-byte limit. Drivers may rely on this when
 * mapping names to backend identifiers, and on a dead-letter topic name splitting back into its
 * topic and group.
 *
 * @throws TypeError naming the kind and the name when the name breaks these rules, for example
 * `Invalid group name "a.b": use lowercase letters, digits, "_" and "-"`.
 */
export function assertName(kind: 'topic' | 'group', name: string): void {
	if (!(kind === 'group' ? GROUP : NAME).test(name)) {
		const allowed = kind === 'group' ? '"_" and "-"' : '".", "_" and "-"';
		throw new TypeError(
			`Invalid ${kind} name "${name}": use lowercase letters, digits, ${allowed}`
		);
	}
}

/** The group that reads a dead-letter topic. */
export const DEAD_LETTER_GROUP = 'dlq';

/** Name of the dead-letter topic for one group of one topic. */
export function deadLetterTopic(topic: string, group: string): string {
	return `${topic}.${group}.dlq`;
}
