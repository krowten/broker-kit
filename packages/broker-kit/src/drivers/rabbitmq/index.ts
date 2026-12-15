/**
 * RabbitMQ driver (AMQP 1.0, RabbitMQ 4.4+ with quorum queues).
 *
 * Topology: one fanout exchange per topic, one durable quorum queue per group bound to it, declared
 * through RabbitMQ's management node over AMQP 1.0. Delays (`notBefore`, `retry`) use the native
 * `x-opt-delivery-time` annotation of quorum queues. Every settle is one disposition: a retry is the
 * `modified` outcome with a delivery time, a dead letter is `modified` with `undeliverable-here`, and
 * the queue moves it to the dead-letter exchange itself (at-least-once dead-lettering). Nothing is
 * republished, so no step can leave a copy behind.
 *
 * @module broker-kit/rabbitmq
 */
import type {
	Capabilities,
	ChannelDescription,
	Delivery,
	Driver,
	Headers,
	OutboundMessage,
	QueueStats,
	Subscription,
	Topology
} from '../../driver.ts';

import { assertName, DEAD_LETTER_GROUP, deadLetterTopic } from '../../driver.ts';
import { HEADER_PREFIX } from '../../message.ts';
import { assertDurationOption } from '../options.ts';

// The slice of rhea this driver calls. rhea's `Connection` satisfies it, and a user is not forced
// to import rhea types into their own code.
type AmqpError = { condition?: string; description?: string };

type AmqpMessage = {
	message_id?: unknown;
	correlation_id?: unknown;
	subject?: unknown;
	content_type?: unknown;
	application_properties?: Record<string, unknown>;
	message_annotations?: Record<string, unknown>;
	body?: unknown;
};

type AmqpOutgoing = {
	to: string;
	body: unknown;
	durable?: boolean;
	message_id?: string;
	subject?: string;
	reply_to?: string;
	content_type?: string;
	application_properties?: Record<string, string>;
	message_annotations?: Record<string, unknown>;
};

type AmqpOutcome = {
	delivery_failed?: boolean;
	undeliverable_here?: boolean;
	message_annotations?: Record<string, unknown>;
};

type AmqpDelivery = {
	accept(): void;
	release(params?: AmqpOutcome): void;
	modified(params?: AmqpOutcome): void;
	remote_state?: { error?: AmqpError } | undefined;
};

type AmqpContext = {
	message?: AmqpMessage;
	delivery?: AmqpDelivery;
	/** On `disconnected`: the socket error, if any. */
	error?: unknown;
};

type AmqpEndpoint = {
	on(event: string, listener: (context: AmqpContext) => void): unknown;
	close(): void;
	readonly error?: unknown;
};

type AmqpSender = AmqpEndpoint & { send(message: AmqpOutgoing): unknown };
type AmqpReceiver = AmqpEndpoint & { add_credit(credit: number): void };

type AmqpSession = AmqpEndpoint & {
	begin(): void;
	open_sender(options: Record<string, unknown>): AmqpSender;
	open_receiver(options: Record<string, unknown>): AmqpReceiver;
};

/**
 * What `connect` has to return: an rhea `Connection`, for example from `rhea.connect(...)`. Typed with
 * only the members the driver calls; the ones built on rhea's own types are left out of this reference.
 */
export type RabbitmqConnection = {
	/** @internal */
	on(event: string, listener: (context: AmqpContext) => void): unknown;
	is_open(): boolean;
	close(): void;
	/** @internal */
	create_session(): AmqpSession;
	/** Missing from rhea's type definitions, present on every rhea 3 connection. */
	set_reconnect?(reconnect: boolean): void;
	readonly container: { message: { data_section(data: Uint8Array): unknown } };
};

/** Options of `rabbitmq(...)`. */
export type RabbitmqOptions = {
	/**
	 * Opens a new connection, usually `() => rhea.connect({ host, port, username, password })`.
	 * Called again after the connection is lost: the driver reconnects itself and turns off rhea's
	 * own reconnect on the connections it gets, which would re-attach links under deliveries the
	 * driver can no longer settle. The driver closes these connections in `close()`.
	 */
	connect: () => RabbitmqConnection | Promise<RabbitmqConnection>;
	/** Prefix of every exchange and queue name. Default `bk`. */
	prefix?: string;
	/**
	 * Quorum queue consumer timeout, ms: a delivery left unsettled this long is taken back by the
	 * broker. Set on every queue at declaration, so changing it needs the queues to be recreated.
	 * Default 1 800 000 (30 minutes).
	 */
	consumerTimeoutMs?: number;
	/**
	 * Credit each consumer grants the broker: how many messages it may hold unsettled, the ones
	 * being handled plus a buffer of the next ones. Never below the subscription's `maxInFlight`,
	 * which still caps how many are handed out at once. Default: twice `maxInFlight`.
	 */
	prefetch?: number;
	/**
	 * Longest a send waits for the broker to confirm a message, ms. A broker under a resource alarm
	 * (disk or memory) stops taking messages without refusing them; past this the send fails, and the
	 * broker may still store the message once the alarm clears. The declarations of `ensure` travel
	 * as messages too and fail after the same time. Default 30 000.
	 */
	publishTimeoutMs?: number;
	/**
	 * Called with errors the driver survives on its own, such as a lost connection it reopens, or a
	 * consumer's failed attempt to connect, which it repeats with backoff. Default `console.error`:
	 * these never reach the bus `onError`.
	 */
	onError?: (error: unknown) => void;
};

const MiB = 1024 * 1024;
const DAY_MS = 24 * 60 * 60 * 1000;
const RECONNECT_MIN_MS = 100;
const RECONNECT_MAX_MS = 10_000;
/**
 * rhea has no connect timeout, and its idle timeout only runs once the socket is up: an attempt made
 * during a network partition sits in TCP's SYN retries (over two minutes on Linux) after the
 * network is back.
 */
const CONNECT_TIMEOUT_MS = 10_000;
/** The broker's default `max_message_size`. It counts the whole encoded message. */
const BROKER_MAX_BYTES = 16 * MiB;
/** CloudEvents AMQP binding: attribute `x` travels as application property `cloudEvents_x`. */
const CE_HEADER = 'ce-';
const CE_PROPERTY = 'cloudEvents_';
/** `deadLetter` headers travel as message annotations with this prefix, the only one allowed. */
const ANNOTATION = 'x-opt-';
const DELIVERY_TIME = 'x-opt-delivery-time';
const PRINTABLE_ASCII = /^[\x20-\x7e]*$/;

const noop = () => {};

const toError = (error: unknown) =>
	error instanceof Error
		? error
		: new Error(
				typeof error === 'object' && error !== null && 'description' in error
					? `${(error as AmqpError).condition}: ${(error as AmqpError).description}`
					: String(error)
			);

const encoder = new TextEncoder();
const utf8 = (value: string) => encoder.encode(value).byteLength;

// rhea only encodes a Node `Buffer` as binary. The global exists in Node, Bun and Deno; it is
// declared here because the build has no Node typings.
declare const Buffer: {
	from(buffer: ArrayBufferLike, byteOffset: number, length: number): Uint8Array;
	concat(list: Uint8Array[]): Uint8Array;
};

/** `Headers` as the CloudEvents AMQP binding (binary mode) lays them out. */
function toAmqp(headers: Headers) {
	const properties: Record<string, string> = {};
	let contentType: string | undefined;
	for (const [name, value] of Object.entries(headers)) {
		if (name === 'content-type') contentType = value;
		else if (name.startsWith(CE_HEADER))
			properties[CE_PROPERTY + name.slice(CE_HEADER.length)] = value;
		else properties[name] = value;
	}
	return { properties, contentType };
}

// A time out of Date's range reads "Invalid Date": toISOString would throw before the core sees it.
const text = (value: unknown) =>
	value instanceof Date && !Number.isNaN(value.getTime()) ? value.toISOString() : String(value);

/** The inverse of `toAmqp`, plus the headers `deadLetter` added as annotations. */
function toHeaders(message: AmqpMessage): Headers {
	const headers: Headers = {};
	for (const [name, value] of Object.entries(message.application_properties ?? {})) {
		// Receivers accept both separators of the binding.
		const ce = name.startsWith(CE_PROPERTY) || name.startsWith('cloudEvents:');
		const attribute = ce ? name.slice(CE_PROPERTY.length) : undefined;
		// The binding's time is an AMQP timestamp, epoch ms. Clients that cannot write that type (any
		// AMQP 0-9-1 client, the Python CloudEvents SDK through pika) send the plain number.
		const timeAsNumber = attribute === 'time' && typeof value === 'number';
		headers[ce ? CE_HEADER + attribute : name] = text(timeAsNumber ? new Date(value) : value);
	}
	if (message.content_type !== undefined && message.content_type !== null) {
		headers['content-type'] = text(message.content_type);
	}
	// The broker's own `x-opt-` annotations are not strings (`x-opt-delivery-time`, `x-opt-deaths`).
	for (const [name, value] of Object.entries(message.message_annotations ?? {})) {
		if (name.startsWith(ANNOTATION) && typeof value === 'string') {
			headers[name.slice(ANNOTATION.length)] = value;
		}
	}
	return headers;
}

/** The body of a data section (or several), or of an AMQP value sent by another client. */
function toBody(body: unknown): Uint8Array {
	const section = body as { typecode?: number; content?: unknown; multiple?: boolean } | undefined;
	const content = section?.typecode === 0x75 ? section.content : body;
	if (content instanceof Uint8Array) return new Uint8Array(content);
	if (content === undefined || content === null) return new Uint8Array();
	try {
		if (Array.isArray(content) && section?.multiple) return new Uint8Array(Buffer.concat(content));
		return encoder.encode(typeof content === 'string' ? content : JSON.stringify(content));
	} catch {
		// Sections that are not bytes, a value JSON cannot hold: an empty body, which the core
		// dead-letters as invalid instead of the consumer failing on it every time.
		return new Uint8Array();
	}
}

type Link = {
	connection: RabbitmqConnection;
	lost: boolean;
	/** Called once when the connection goes away. */
	onLost: Set<() => void>;
	publisher?: Publisher | undefined;
	manager?: Manager | undefined;
};

type Pending<T> = { resolve: (value: T) => void; reject: (error: Error) => void };
/** `send` resolves true when the broker stored the message, false when nothing took it. */
type Publisher = { send(message: AmqpOutgoing): Promise<boolean>; dead: boolean };
type Manager = (method: string, path: string, body?: unknown) => Promise<unknown>;

/** A session that ends when it is closed, when the broker ends it or with the connection. */
function openSession(link: Link, onEnd: (error?: unknown) => void) {
	const session = link.connection.create_session();
	let ended = false;
	const end = (error?: unknown) => {
		if (ended) return;
		ended = true;
		link.onLost.delete(end);
		onEnd(error);
	};
	if (link.lost) queueMicrotask(() => end());
	else link.onLost.add(end);
	session.on('session_close', () => end(session.error));
	session.on('session_error', noop);
	session.begin();
	return { session, end };
}

function openPublisher(link: Link, timeoutMs: number): Publisher {
	const pending = new Map<unknown, Pending<boolean>>();
	const publisher: Publisher = { dead: false, send: () => Promise.resolve(false) };
	const fail = (error?: unknown) => {
		publisher.dead = true;
		if (link.publisher === publisher) link.publisher = undefined;
		const reason = toError(error ?? 'the RabbitMQ connection was lost before the confirmation');
		for (const p of pending.values()) p.reject(reason);
		pending.clear();
	};
	const { session } = openSession(link, fail);
	// Anonymous terminus: every message names its exchange or queue in `to`.
	const sender = session.open_sender({ target: {} });
	const settle = (outcome: 'accepted' | 'released' | 'rejected') => (context: AmqpContext) => {
		const p = pending.get(context.delivery);
		if (!p) return;
		pending.delete(context.delivery);
		if (outcome === 'rejected') {
			p.reject(toError(context.delivery?.remote_state?.error ?? 'the broker refused the message'));
		} else p.resolve(outcome === 'accepted');
	};
	sender.on('accepted', settle('accepted'));
	// Released: no queue took it (a topic without groups, a targeted group that does not exist).
	sender.on('released', settle('released'));
	sender.on('rejected', settle('rejected'));
	sender.on('modified', settle('rejected'));
	sender.on('sender_error', noop);
	sender.on('sender_close', () => fail(sender.error));
	publisher.send = (message) =>
		new Promise<boolean>((resolve, reject) => {
			if (publisher.dead) return reject(new Error('the RabbitMQ publisher is closed'));
			const delivery = sender.send(message);
			// rhea keeps a message it has no credit for and sends it once credit comes: after the
			// timeout the broker may still store it.
			const timer = setTimeout(() => {
				pending.delete(delivery);
				reject(
					new Error(
						`RabbitMQ did not confirm the message within ${timeoutMs} ms (a resource alarm on the broker?); it may still store it`
					)
				);
			}, timeoutMs);
			pending.set(delivery, {
				resolve: (value) => (clearTimeout(timer), resolve(value)),
				reject: (error) => (clearTimeout(timer), reject(error))
			});
		});
	return publisher;
}

/** Replies the management link can take before it grants more credit. */
const MANAGEMENT_CREDIT = 64;

/** RabbitMQ's management node (HTTP over AMQP 1.0, v2 addresses): one paired link per connection. */
function openManager(link: Link, timeoutMs: number): Manager {
	const pending = new Map<string, Pending<AmqpMessage>>();
	let dead = false;
	// Also settled when the link fails before it opened, so that no request waits for it forever.
	let opened = () => {};
	const fail = (error?: unknown) => {
		dead = true;
		opened();
		if (link.manager === manage) link.manager = undefined;
		const reason = toError(error ?? 'the RabbitMQ connection was lost');
		for (const p of pending.values()) p.reject(reason);
		pending.clear();
	};
	const { session } = openSession(link, fail);
	const name = `broker-kit-management-${crypto.randomUUID()}`;
	const sender = session.open_sender({
		name,
		target: { address: '/management' },
		snd_settle_mode: 1,
		properties: { paired: true }
	});
	sender.on('sender_error', noop);
	sender.on('sender_close', () => fail(sender.error));
	// rhea keys a session's links by name: the receiver of the pair may only be attached once the
	// sender is, or its attach replaces the sender's before it is sent.
	const ready = new Promise<void>((resolve) => {
		opened = resolve;
		sender.on('sender_open', () => {
			const receiver = session.open_receiver({
				name,
				source: { address: '/management' },
				credit_window: 0,
				properties: { paired: true }
			});
			receiver.on('receiver_error', noop);
			receiver.on('receiver_close', () => fail(receiver.error));
			// rhea writes a session's transfers before its links' flow frames in one pass, so a request
			// sent in the same tick as the credit grant reaches the broker first, and the broker closes
			// the link ("insufficient credit"). Node's nextTick ordering hid that; Deno's does not.
			// Waiting one macrotask lets the flow frame go out before the first request.
			receiver.on('receiver_open', () => {
				receiver.add_credit(MANAGEMENT_CREDIT);
				setTimeout(resolve, 0);
			});
			receiver.on('message', ({ message }) => {
				receiver.add_credit(1);
				const p = pending.get(String(message?.correlation_id));
				pending.delete(String(message?.correlation_id));
				if (message) p?.resolve(message);
			});
		});
	});
	const manage: Manager = async (method, path, body = null) => {
		const id = crypto.randomUUID();
		let timer: ReturnType<typeof setTimeout> | undefined;
		// Requests are messages too: under a resource alarm the broker grants no credit for them.
		const reply = await new Promise<AmqpMessage>((resolve, reject) => {
			let expired = false;
			timer = setTimeout(() => {
				expired = true;
				pending.delete(id);
				reject(
					new Error(
						`RabbitMQ did not answer ${method} ${path} within ${timeoutMs} ms (a resource alarm on the broker?)`
					)
				);
			}, timeoutMs);
			ready.then(() => {
				if (expired) return;
				if (dead) return reject(new Error('the RabbitMQ management link is closed'));
				pending.set(id, { resolve, reject });
				sender.send({ message_id: id, to: path, subject: method, reply_to: '$me', body });
			}, reject);
		}).finally(() => clearTimeout(timer));
		const status = Number(reply.subject);
		if (status >= 200 && status < 300) return reply.body;
		throw Object.assign(new Error(`RabbitMQ ${method} ${path}: ${status} ${text(reply.body)}`), {
			status
		});
	};
	return manage;
}

/** `at`: when the broker pushed it, which is when its consumer timeout started. */
type Incoming = { message: AmqpMessage; delivery: AmqpDelivery; session: Consumer; at: number };

type Consumer = {
	receiver: AmqpReceiver;
	dead: boolean;
	/** Being released: no new settle starts. */
	closing: boolean;
	error?: unknown;
	/** Deliveries of this session not settled yet, also the ones still in the inbox. */
	unsettled: Set<AmqpDelivery>;
	/** Credit granted and not used by a delivery yet. */
	credit: number;
	/** Resolves once the broker ended the session or the connection is gone. */
	ended: Promise<void>;
	close(): void;
	/** What the dispositions rhea has not written yet settle with, see `dispose`. */
	batch?: 'accepted' | 'other' | undefined;
	written?: Promise<void>;
};

/**
 * Settles through rhea without letting it merge different outcomes. rhea 3.0.5 writes the
 * dispositions of one tick as ranges and puts the second delivery of every range into it without
 * comparing outcomes (`write_dispositions` in lib/session.js): an ack and a retry settled together
 * would both be accepted. So a batch is either accepts only or one other outcome, and the next waits
 * until rhea, on `process.nextTick`, wrote the current one.
 */
async function dispose(consumer: Consumer, kind: 'accepted' | 'other', action: () => void) {
	while (consumer.batch && (kind === 'other' || consumer.batch === 'other')) {
		await consumer.written;
	}
	if (!consumer.batch) {
		consumer.written = new Promise((resolve) =>
			setTimeout(() => {
				consumer.batch = undefined;
				resolve();
			}, 0)
		);
	}
	consumer.batch = kind;
	action();
}

/**
 * Creates the RabbitMQ driver (AMQP 1.0 with `rhea`, RabbitMQ 4.4 or newer): a fanout exchange per
 * topic and a quorum queue per group, with native delays and dead-lettering.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/drivers/rabbitmq.ts#rabbitmq-setup -->
 * ```ts
 * import rhea from 'rhea';
 * import { rabbitmq } from 'broker-kit/rabbitmq';
 *
 * const driver = rabbitmq({
 * 	connect: () =>
 * 		rhea.connect({
 * 			host: 'localhost',
 * 			port: 5672,
 * 			username: 'user',
 * 			password: 'password',
 * 			// rhea drops a connection on which nothing arrived for twice this long (20 s).
 * 			idle_time_out: 10_000
 * 		}),
 * 	prefix: 'myapp'
 * });
 * ```
 */
export function rabbitmq(options: RabbitmqOptions): Driver {
	const {
		connect,
		prefix = 'bk',
		consumerTimeoutMs = 30 * 60 * 1000,
		prefetch,
		publishTimeoutMs = 30_000,
		onError = (error: unknown) => console.error(error)
	} = options;
	assertDurationOption('publishTimeoutMs', publishTimeoutMs);
	if (!/^[a-z0-9][a-z0-9._-]{0,31}$/.test(prefix)) {
		throw new TypeError(
			`Invalid prefix "${prefix}": use up to 32 lowercase letters, digits, ".", "_" and "-"`
		);
	}
	if (!Number.isSafeInteger(consumerTimeoutMs) || consumerTimeoutMs < 1000) {
		throw new RangeError('consumerTimeoutMs must be an integer of at least 1000');
	}
	if (prefetch !== undefined && !(Number.isSafeInteger(prefetch) && prefetch >= 1)) {
		throw new RangeError('prefetch must be a positive integer');
	}

	const capabilities: Capabilities = {
		// Verified: the broker accepts and holds delays up to 100 years. A year is plenty for jobs, and
		// every delayed message stays in the queue's memory (about 4x the footprint of a ready one).
		maxDelayMs: 365 * DAY_MS,
		lease: { kind: 'connection', maxMs: consumerTimeoutMs, extend: false },
		dedup: null,
		confirm: 'durable',
		// The broker counts the whole encoded message against 16 MiB; 64 KiB is left for the AMQP
		// sections and the names the driver adds. `publish` also checks an upper bound of the encoding.
		maxMessageBytes: BROKER_MAX_BYTES - 64 * 1024
	};

	const exchangeOf = (topic: string) => `${prefix}.${topic}`;
	// ":" cannot occur in a topic or group name, so (topic, group) pairs never collide.
	const queueOf = (topic: string, group: string) => `${prefix}.${topic}:${group}`;
	const exchangeAddress = (topic: string) => `/exchanges/${encodeURIComponent(exchangeOf(topic))}`;
	const queueAddress = (topic: string, group: string) =>
		`/queues/${encodeURIComponent(queueOf(topic, group))}`;

	let closed = false;
	let link: Promise<Link> | undefined;
	/** Wake-ups of this driver's consumers, so that `close` can end them. */
	const wakers = new Set<() => void>();
	/** Per consume call: messages the broker already pushed here that were not yet delivered. */
	const buffers = new Set<{ queue: string; size: () => number }>();

	const getLink = (): Promise<Link> => {
		if (closed) return Promise.reject(new Error('rabbitmq driver is closed'));
		if (!link) {
			const pending: Promise<Link> = (async () => {
				const connection = await connect();
				connection.set_reconnect?.(false);
				const own: Link = { connection, lost: false, onLost: new Set() };
				let opened = connection.is_open();
				const lost = (context?: AmqpContext) => {
					if (link === pending) link = undefined;
					if (own.lost) return;
					own.lost = true;
					// Only a connection that was up: a failed attempt rejects whatever waited for it.
					if (opened && !closed) {
						onError(
							new Error('The RabbitMQ connection was lost; the driver reopens it on next use', {
								cause: context?.error
							})
						);
					}
					for (const end of [...own.onLost]) end();
				};
				// Listeners here keep rhea from re-throwing errors on its container.
				for (const event of [
					'connection_error',
					'session_error',
					'sender_error',
					'receiver_error',
					'protocol_error',
					'error'
				]) {
					connection.on(event, noop);
				}
				connection.on('connection_close', lost);
				connection.on('disconnected', lost);
				if (!connection.is_open()) {
					await new Promise<void>((resolve, reject) => {
						const timer = setTimeout(() => {
							// rhea closes it as soon as the socket connects, if it ever does.
							connection.close();
							reject(
								new Error(`The RabbitMQ connection did not open within ${CONNECT_TIMEOUT_MS} ms`)
							);
						}, CONNECT_TIMEOUT_MS);
						connection.on('connection_open', () => {
							clearTimeout(timer);
							resolve();
						});
						own.onLost.add(() => {
							clearTimeout(timer);
							reject(new Error('Could not open the RabbitMQ connection'));
						});
					});
				}
				if (closed) {
					connection.close();
					throw new Error('rabbitmq driver is closed');
				}
				opened = true;
				return own;
			})();
			pending.catch(() => {
				if (link === pending) link = undefined;
			});
			link = pending;
		}
		return link;
	};

	const manage = async (method: string, path: string, body?: unknown) => {
		const current = await getLink();
		current.manager ??= openManager(current, publishTimeoutMs);
		return current.manager(method, path, body);
	};

	const send = async (message: AmqpOutgoing) => {
		const current = await getLink();
		current.publisher ??= openPublisher(current, publishTimeoutMs);
		return current.publisher.send(message);
	};

	const delayed = (delayMs: number) => {
		if (!(delayMs > 0)) return undefined;
		if (delayMs > capabilities.maxDelayMs) {
			throw new RangeError(
				`Delay of ${delayMs} ms is above the limit of ${capabilities.maxDelayMs} ms`
			);
		}
		// A `Date` is encoded as an AMQP timestamp, which the broker reads as the delivery time.
		return { [DELIVERY_TIME]: new Date(Date.now() + delayMs) };
	};

	async function* consume(sub: Subscription, signal: AbortSignal): AsyncGenerator<Delivery> {
		assertName('topic', sub.topic);
		assertName('group', sub.group);
		if (
			sub.deadLetterTopic !== sub.topic &&
			sub.deadLetterTopic !== deadLetterTopic(sub.topic, sub.group)
		) {
			// The queue dead-letters to the exchange `ensure` declared for it, nowhere else.
			throw new TypeError(
				`The RabbitMQ driver dead-letters to "${deadLetterTopic(sub.topic, sub.group)}" only, not "${sub.deadLetterTopic}"`
			);
		}
		const queue = queueOf(sub.topic, sub.group);
		const maxInFlight = Math.min(Math.max(Math.floor(sub.maxInFlight), 1), 65535);
		const credit = Math.min(Math.max(prefetch ?? 2 * maxInFlight, maxInFlight), 65535);
		// Every flow frame is a Raft command of the quorum queue: top up in batches once half of the
		// buffer is free. Without a buffer (credit = maxInFlight) every settle tops up at once.
		const refillAt = Math.max(1, Math.ceil((credit - maxInFlight) / 2));
		const refill = (consumer: Consumer) => {
			const free = credit - consumer.unsettled.size - consumer.credit;
			if (free < refillAt) return;
			consumer.credit += free;
			consumer.receiver.add_credit(free);
		};
		type Held = { busy: boolean; settled: boolean };
		const held = new Set<Held>();
		let inbox: Incoming[] = [];
		let wakeUp: (() => void) | undefined;
		let current: Consumer | undefined;

		const notify = () => {
			const wake = wakeUp;
			wakeUp = undefined;
			wake?.();
		};
		wakers.add(notify);
		const buffer = { queue, size: () => inbox.filter((item) => !item.session.dead).length };
		buffers.add(buffer);
		const idle = () =>
			new Promise<void>((resolve) => {
				wakeUp = resolve;
			});
		const pause = (ms: number) =>
			new Promise<void>((resolve) => {
				const done = () => {
					clearTimeout(timer);
					resolve();
				};
				const timer = setTimeout(done, ms);
				wakeUp = done;
			});

		const open = async (): Promise<Consumer> => {
			const own = await getLink();
			let ended!: () => void;
			const consumer = {
				dead: false,
				closing: false,
				unsettled: new Set<AmqpDelivery>(),
				credit: 0,
				ended: new Promise<void>((resolve) => {
					ended = resolve;
				})
			} as Consumer;
			const { session } = openSession(own, (error) => {
				consumer.dead = true;
				consumer.error ??= error;
				ended();
				notify();
			});
			// No credit window (rhea's refills on receipt, not on settle): `refill` keeps the unsettled
			// deliveries plus the outstanding credit at `credit`, so the broker never pushes more.
			const receiver = session.open_receiver({
				source: { address: queueAddress(sub.topic, sub.group) },
				autoaccept: false,
				credit_window: 0
			});
			consumer.receiver = receiver;
			let closing = false;
			consumer.close = () => {
				if (closing) return;
				closing = true;
				receiver.close();
				session.close();
			};
			receiver.on('receiver_error', noop);
			receiver.on('receiver_open', () => refill(consumer));
			// The broker detached the link (queue deleted or not found, failover): start over.
			receiver.on('receiver_close', () => {
				consumer.error ??= receiver.error;
				consumer.close();
				consumer.dead = true;
				notify();
			});
			receiver.on('message', ({ message, delivery }) => {
				if (!message || !delivery) return;
				consumer.credit--;
				consumer.unsettled.add(delivery);
				inbox.push({ message, delivery, session: consumer, at: Date.now() });
				notify();
			});
			return consumer;
		};

		/** Gives every unsettled delivery of a session back at once, without counting a failure. */
		const releaseSession = async (consumer: Consumer) => {
			if (consumer.dead || consumer.closing) return;
			// No new settle starts; the ones already started go out first, then the session is dead.
			consumer.closing = true;
			await dispose(consumer, 'other', noop);
			consumer.dead = true;
			consumer.unsettled.clear();
			// Detaching the link returns every unsettled delivery the way a release does (attempt + 1,
			// no failure counted). Releasing them one by one would leave the link its unused credit,
			// and the broker would push the released messages straight back to it before the detach.
			consumer.close();
			// The broker applies the detach before it answers the end of the session.
			await consumer.ended;
		};

		let releasing: Promise<void> | undefined;
		const onAbort = () => {
			if (current) releasing = releaseSession(current);
			notify();
		};

		const deliver = ({ message, delivery, session }: Incoming): Delivery => {
			const headers = toHeaders(message);
			// Every return of the message to this queue counts, whatever the reason. Settles never set
			// `delivery-failed`: the broker carries `x-delivery-count` into the dead-letter queue and
			// reports it there as `x-acquired-count` until the first return (rabbit_fifo_client).
			const acquired = Number(message.message_annotations?.['x-acquired-count'] ?? 0);
			const id = String(message.message_id ?? headers['ce-id'] ?? '');
			const body = toBody(message.body);
			const mine: Held = { busy: false, settled: false };
			held.add(mine);

			const settle = async (action: () => void, kind: 'accepted' | 'other' = 'other') => {
				if (mine.settled || mine.busy) return;
				mine.busy = true;
				try {
					// A dead session means the broker already took the message back. A disposition after the
					// consumer timeout took it back is ignored by the broker. After close() the connection is
					// still closing, and a disposition sent now would reach the broker before the close does.
					if (!closed && !session.dead && !session.closing && session.unsettled.has(delivery)) {
						await dispose(session, kind, () => {
							if (session.dead || !session.unsettled.delete(delivery)) return;
							action();
							refill(session);
						});
					}
					mine.settled = true;
				} finally {
					mine.busy = false;
				}
				held.delete(mine);
				notify();
			};
			const outcome = (annotations: Record<string, unknown> | undefined, deadLetter = false) =>
				settle(() =>
					delivery.modified({
						delivery_failed: false,
						undeliverable_here: deadLetter,
						...(annotations && { message_annotations: annotations })
					})
				);

			return {
				id,
				headers,
				body,
				attempt: acquired + 1,
				ack: () => settle(() => delivery.accept(), 'accepted'),
				// Back to the same queue, held there until the delivery time: no copy, no other group.
				retry: async (delayMs) => outcome(delayed(delayMs)),
				// The queue dead-letters it to the group's dead-letter exchange (at-least-once
				// dead-lettering) with the extra headers as `x-opt-` annotations.
				deadLetter: (extra) =>
					outcome(
						Object.fromEntries(
							Object.entries(extra).map(([name, value]) => [ANNOTATION + name, value])
						),
						true
					),
				release: () => settle(() => delivery.release())
			};
		};

		signal.addEventListener('abort', onAbort, { once: true });
		let backoff = RECONNECT_MIN_MS;
		try {
			while (!signal.aborted && !closed) {
				let session: Consumer;
				try {
					session = await open();
				} catch (error) {
					// Wrong credentials or an unreachable broker would otherwise retry here unnoticed.
					if (!signal.aborted && !closed) onError(error);
					await pause(backoff);
					backoff = Math.min(backoff * 2, RECONNECT_MAX_MS);
					continue;
				}
				backoff = RECONNECT_MIN_MS;
				current = session;
				if (signal.aborted) onAbort();
				while (!signal.aborted && !closed && !session.dead) {
					if (inbox.length > 0 && held.size < maxInFlight) {
						const next = inbox.shift()!;
						// Buffered for half the consumer timeout: give it back rather than start it so late
						// that the broker hands it to another consumer while it runs.
						if (Date.now() - next.at >= consumerTimeoutMs / 2) void deliver(next).release();
						else yield deliver(next);
					} else {
						await idle();
					}
				}
				// Whatever the session still had in the inbox is back in the queue by now.
				inbox = inbox.filter((item) => item.session !== session);
				if ((session.error as AmqpError | undefined)?.condition === 'amqp:not-found') {
					throw new Error(
						`Group "${sub.group}" of topic "${sub.topic}" does not exist: call ensure()`,
						{ cause: toError(session.error) }
					);
				}
				if (session.dead && !signal.aborted && !closed) await pause(RECONNECT_MIN_MS);
			}
		} finally {
			signal.removeEventListener('abort', onAbort);
			wakers.delete(notify);
			buffers.delete(buffer);
			// Ending the iteration without aborting stops consuming too: an open session would keep its
			// credit and take messages nobody reads.
			if (!releasing && current && !closed) releasing = releaseSession(current);
			// Closing the driver right after would cut the connection under the releases and the acks
			// sent just before them, and the broker could hand those messages out again.
			await releasing;
		}
	}

	const exchange = (name: string) =>
		manage('PUT', `/exchanges/${encodeURIComponent(exchangeOf(name))}`, {
			type: 'fanout',
			durable: true,
			auto_delete: false,
			internal: false,
			arguments: {}
		});

	const declareGroup = async (topic: string, group: string) => {
		const queue = queueOf(topic, group);
		const dead = group === DEAD_LETTER_GROUP ? undefined : deadLetterTopic(topic, group);
		await manage('PUT', `/queues/${encodeURIComponent(queue)}`, {
			durable: true,
			exclusive: false,
			auto_delete: false,
			arguments: {
				'x-queue-type': 'quorum',
				// Without this the broker drops a message after 20 failed deliveries; the core decides when
				// to give up on a message.
				'x-delivery-limit': -1,
				'x-consumer-timeout': consumerTimeoutMs,
				// The broker moves a dead letter with publisher confirms of its own: no loss, no copy.
				// At-least-once dead-lettering needs `reject-publish`; without a length limit it never
				// rejects anything.
				...(dead && {
					'x-dead-letter-exchange': exchangeOf(dead),
					'x-dead-letter-strategy': 'at-least-once',
					'x-overflow': 'reject-publish'
				})
			}
		});
		await manage('POST', '/bindings', {
			source: exchangeOf(topic),
			binding_key: '',
			arguments: {},
			destination_queue: queue
		});
	};

	return {
		name: 'rabbitmq',
		capabilities,

		async ensure(topology: Topology) {
			for (const { name, groups } of topology.topics) {
				assertName('topic', name);
				for (const group of groups) assertName('group', group);
			}
			for (const { name, groups } of topology.topics) {
				await exchange(name);
				for (const group of groups) {
					// The group of a dead-letter topic has no dead-letter topic of its own.
					if (group !== DEAD_LETTER_GROUP) {
						const dead = deadLetterTopic(name, group);
						await exchange(dead);
						await declareGroup(dead, DEAD_LETTER_GROUP);
					}
					await declareGroup(name, group);
				}
			}
		},

		async publish(messages: OutboundMessage[]) {
			const now = Date.now();
			const prepared = messages.map((message) => {
				assertName('topic', message.topic);
				if (message.group !== undefined) assertName('group', message.group);
				const { properties, contentType } = toAmqp(message.headers);
				if (contentType !== undefined && !PRINTABLE_ASCII.test(contentType)) {
					// The AMQP `content-type` property is a symbol: ASCII only.
					throw new TypeError(`Message ${message.id}: content-type must be printable ASCII`);
				}
				// An upper bound of the encoded size: 10 bytes of AMQP framing per name and value, the
				// properties, the address and the delivery time in 1 KiB. Past the limit the broker ends
				// the whole session, so the driver refuses first.
				let size = message.body.byteLength + utf8(message.id) + 1024;
				for (const [name, value] of Object.entries(properties)) {
					size += utf8(name) + utf8(value) + 10;
				}
				if (size > BROKER_MAX_BYTES) {
					throw new RangeError(
						`Message ${message.id} is about ${size} bytes encoded, the limit is ${BROKER_MAX_BYTES}`
					);
				}
				const annotations = delayed((message.notBefore ?? 0) - now);
				const { body } = message;
				return {
					message,
					amqp: {
						// A targeted message goes straight to the group's queue; a queue that does not exist
						// releases it, which drops it.
						to:
							message.group === undefined
								? exchangeAddress(message.topic)
								: queueAddress(message.topic, message.group),
						durable: true,
						message_id: message.id,
						...(contentType !== undefined && { content_type: contentType }),
						application_properties: properties,
						...(annotations && { message_annotations: annotations }),
						body: Buffer.from(body.buffer, body.byteOffset, body.byteLength)
					}
				};
			});
			const { connection } = await getLink();
			await Promise.all(
				prepared.map(({ message, amqp }) =>
					send({ ...amqp, body: connection.container.message.data_section(amqp.body) }).catch(
						(error: unknown) => {
							if (/not-found/.test(toError(error).message)) {
								throw new Error(
									`Exchange "${exchangeOf(message.topic)}" does not exist: call ensure()`,
									{
										cause: error
									}
								);
							}
							throw error;
						}
					)
				)
			);
		},

		consume,

		async describe(topic: string, group?: string): Promise<ChannelDescription> {
			assertName('topic', topic);
			if (group !== undefined) assertName('group', group);
			return {
				protocol: 'amqp',
				protocolVersion: '1.0',
				// As `toAmqp` lays them out; `deadLetter` adds its headers as annotations.
				headerName: (name) =>
					name === 'content-type'
						? null
						: name.startsWith(CE_HEADER)
							? CE_PROPERTY + name.slice(CE_HEADER.length)
							: name.startsWith(`${HEADER_PREFIX}dead-letter-`)
								? ANNOTATION + name
								: name,
				// The AMQP 1.0 target `publish` sends to; AMQP 0-9-1 clients use the exchange below.
				address: exchangeAddress(topic),
				channel: {
					bindings: {
						amqp: {
							is: 'routingKey',
							exchange: {
								name: exchangeOf(topic),
								type: 'fanout',
								durable: true,
								autoDelete: false
							},
							bindingVersion: '0.3.0'
						}
					}
				},
				...(group !== undefined && {
					receive: {
						'x-amqp-queue': { name: queueOf(topic, group), address: queueAddress(topic, group) }
					}
				})
			};
		},

		async stats(topic: string, group: string): Promise<QueueStats> {
			assertName('topic', topic);
			assertName('group', group);
			const queue = queueOf(topic, group);
			const info = (await manage('GET', `/queues/${encodeURIComponent(queue)}`)) as {
				message_count?: unknown;
			};
			// The management node only reports ready messages: unsettled and delayed ones are invisible
			// (the HTTP management API shows them, with a lag of seconds). The broker pushes the next
			// message to a consumer as soon as it has credit, so the ones buffered in this process, not
			// handed out yet, count as waiting too.
			let buffered = 0;
			for (const b of buffers) if (b.queue === queue) buffered += b.size();
			return { waiting: Number(info.message_count ?? 0) + buffered };
		},

		async close() {
			closed = true;
			for (const wake of [...wakers]) wake();
			const opened = link;
			link = undefined;
			// Closing the connection hands unsettled deliveries back to their queues.
			await opened?.then(({ connection }) => connection.close()).catch(noop);
		}
	};
}
