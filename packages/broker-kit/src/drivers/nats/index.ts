/**
 * NATS JetStream driver. One stream per topic (retention `Interest`, so every group keeps its own
 * delivery state) and one durable pull consumer per group. Needs NATS Server 2.12 or newer: delayed
 * messages use the Message Scheduler. The NATS JetStream page under Drivers in the documentation covers
 * setup, options and failure modes.
 *
 * @module broker-kit/nats
 */
import type {
	ConsumerMessages,
	JetStreamClient,
	JetStreamManager,
	JsMsg
} from '@nats-io/jetstream';
import type { NatsConnection } from '@nats-io/transport-node';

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

import {
	AckPolicy,
	DeliverPolicy,
	JetStreamApiError,
	jetstream,
	jetstreamManager,
	RetentionPolicy
} from '@nats-io/jetstream';
import { headers as natsHeaders } from '@nats-io/transport-node';

import { assertName, DEAD_LETTER_GROUP, deadLetterTopic } from '../../driver.ts';
import { LIBRARY_HEADERS } from '../../message.ts';
import { assertDurationOption } from '../options.ts';

/** Options of `nats(...)`. */
export type NatsOptions = {
	/** A connected client, for example from `@nats-io/transport-node`. The driver never closes it. */
	connection: NatsConnection;
	/** Prefix of stream names and subjects: letters, digits, `_` and `-`. Default `bk`. */
	prefix?: string;
	/**
	 * Deduplication window for `dedupKey`, ms: the stream's `duplicate_window`, which `ensure` sets on
	 * new and existing streams alike. Default 120 000.
	 */
	dedupWindowMs?: number;
	/** Replicas of every stream, 1 to 5. Default 1. */
	replicas?: number;
	/**
	 * Called when the connection is lost or goes stale, and with errors the server reports on it. The
	 * client reconnects by itself and consumers wait it out, so these never reach the bus `onError`.
	 * Default `console.error`.
	 */
	onError?: (error: unknown) => void;
};

/** The scheduler is the reason for 2.12: it is the only way to hold a message back on the server. */
const MIN_SERVER_VERSION = [2, 12, 0] as const;
/** `nak(delay)` keeps the message in server memory and the scheduler is a stored message: a week is plenty. */
const MAX_DELAY_MS = 7 * 24 * 3_600_000;
/** The server accepts any AckWait; this only bounds how long a crashed consumer can sit on a message. */
const MAX_LEASE_MS = 12 * 3_600_000;
/** AckWait of a consumer before the first `consume` sets the real one. */
const DEFAULT_LEASE_MS = 30_000;
/** One pull request lives this long on the server, ms. The client minimum is 1000. */
const FETCH_EXPIRES_MS = 5000;
/** Consecutive failed pulls before `consume` gives up. */
const MAX_PULL_FAILURES = 5;
/** Internal consumer that keeps scheduled messages alive under `Interest` retention (see `ensure`). */
const SCHEDULE_CONSUMER = '_sched';
/** Carries the message id when `ce-id` does not. */
const ID_HEADER = 'x-broker-kit-id';

// The CloudEvents NATS binding puts every attribute in a `ce-` header, the content type included
// (`ce-datacontenttype`), and percent-encodes attribute values outside printable ASCII.
const CONTENT_TYPE = 'ce-datacontenttype';
const utf8 = new TextEncoder();

/** Percent-encodes space, `"`, `%` and everything outside U+0021-U+007E, as the binding requires. */
function encodeAttribute(value: string): string {
	let out = '';
	for (const char of value) {
		const code = char.codePointAt(0)!;
		if (code >= 0x21 && code <= 0x7e && char !== '"' && char !== '%') out += char;
		else
			for (const byte of utf8.encode(char))
				out += `%${byte.toString(16).toUpperCase().padStart(2, '0')}`;
	}
	return out;
}

/** Undoes a quoted string, then one round of percent-decoding, which a value that is not valid skips. */
function decodeAttribute(value: string): string {
	const unquoted =
		value.length > 1 && value.startsWith('"') && value.endsWith('"')
			? value.slice(1, -1).replace(/\\(.)/g, '$1')
			: value;
	try {
		return decodeURIComponent(unquoted);
	} catch {
		return unquoted;
	}
}
const NS_PER_MS = 1_000_000;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** `.` and `_` are not allowed (or ambiguous) in stream and consumer names; `_` always starts an escape. */
const escapeName = (name: string) => name.replaceAll('_', '_u').replaceAll('.', '_p');

async function sha256Hex(text: string): Promise<string> {
	const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
	return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

const isMissing = (error: unknown) => error instanceof JetStreamApiError && error.status === 404;

/** Runs `create` unless `exists` finds the resource; a lost creation race counts as success. */
async function createIfMissing(
	exists: () => Promise<unknown>,
	create: () => Promise<unknown>
): Promise<void> {
	try {
		await exists();
		return;
	} catch (error) {
		if (!isMissing(error)) throw error;
	}
	try {
		await create();
	} catch (error) {
		try {
			await exists();
		} catch {
			throw error;
		}
	}
}

function parseVersion(version: string): number[] {
	return version
		.split(/[.-]/)
		.slice(0, 3)
		.map((part) => Number.parseInt(part, 10) || 0);
}

function assertServerVersion(connection: NatsConnection): void {
	const version = connection.info?.version ?? '';
	const parsed = parseVersion(version);
	for (let i = 0; i < MIN_SERVER_VERSION.length; i++) {
		const [have, need] = [parsed[i] ?? 0, MIN_SERVER_VERSION[i]!];
		if (have > need) return;
		if (have < need) {
			throw new Error(
				`The NATS driver needs NATS Server ${MIN_SERVER_VERSION.join('.')} or newer (Message Scheduler); connected to ${version || 'an unknown version'}`
			);
		}
	}
}

/**
 * Creates the NATS JetStream driver over a connection you own (NATS Server 2.12 or newer, clients
 * 3.2 or newer): a stream per topic and a durable pull consumer per group.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/drivers/nats.ts#nats-setup -->
 * ```ts
 * import { connect } from '@nats-io/transport-node';
 * import { nats } from 'broker-kit/nats';
 *
 * const connection = await connect({ servers: 'nats://localhost:4222' });
 * const driver = nats({ connection });
 * ```
 */
export function nats(options: NatsOptions): Driver {
	const {
		connection,
		prefix = 'bk',
		dedupWindowMs = 120_000,
		replicas = 1,
		onError = (error: unknown) => console.error(error)
	} = options;
	assertDurationOption('dedupWindowMs', dedupWindowMs);
	if (!/^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$/.test(prefix)) {
		throw new TypeError(
			`Invalid prefix "${prefix}": use up to 32 letters, digits, "_" and "-", starting with a letter or digit`
		);
	}
	if (!Number.isInteger(replicas) || replicas < 1 || replicas > 5) {
		throw new RangeError('replicas must be an integer from 1 to 5');
	}

	const capabilities: Capabilities = {
		maxDelayMs: MAX_DELAY_MS,
		lease: { kind: 'timer', maxMs: MAX_LEASE_MS, extend: true },
		dedup: { windowMs: dedupWindowMs },
		confirm: 'durable',
		maxMessageBytes: connection.info?.max_payload ?? 1_048_576
	};

	const closing = new AbortController();
	const stopped = () => closing.signal.aborted;

	// shortcut: the status iterator of a closed driver lives until the next status or the connection's
	// end; drivers live as long as their connection in practice.
	void (async () => {
		for await (const status of connection.status()) {
			if (stopped()) break;
			if (status.type === 'disconnect') {
				onError(
					new Error(`The NATS connection to ${status.server} was lost; the client reconnects`)
				);
			} else if (status.type === 'staleConnection') {
				onError(
					new Error('The NATS connection went stale (no reply to pings); the client reconnects')
				);
			} else if (status.type === 'error') {
				onError(status.error);
			}
		}
	})().catch(onError);
	const assertOpen = () => {
		if (stopped()) throw new Error('nats driver is closed');
	};

	let clients: Promise<{ js: JetStreamClient; jsm: JetStreamManager }> | undefined;
	const getClients = () =>
		(clients ??= (async () => {
			assertServerVersion(connection);
			return { js: jetstream(connection), jsm: await jetstreamManager(connection) };
		})().catch((error: unknown) => {
			// A failure while the server was unreachable must not stick: the next call tries again.
			clients = undefined;
			throw error;
		}));

	/** Stream name and the subject prefix of a topic. Short names stay readable, long ones get a hash. */
	const topicNames = async (topic: string) => {
		let key = escapeName(topic);
		if (key.length > 100) key = `${key.slice(0, 60)}_h${(await sha256Hex(topic)).slice(0, 24)}`;
		return {
			stream: `${prefix}_${key}`,
			subject: `${prefix}.${key}`,
			scheduleSubject: `${prefix}.${key}.s`,
			// A targeted message goes to the subject of one group; the group's consumer filters it too.
			groupSubject: (group: string) => `${prefix}.${key}.g.${escapeName(group)}`
		};
	};

	async function ensureTopic(topic: string, groups: string[]) {
		const { jsm } = await getClients();
		const { stream, subject, scheduleSubject, groupSubject } = await topicNames(topic);
		await createIfMissing(
			() => jsm.streams.info(stream),
			() =>
				jsm.streams.add({
					name: stream,
					subjects: [subject, `${subject}.g.*`, `${scheduleSubject}.>`],
					retention: RetentionPolicy.Interest,
					num_replicas: replicas,
					duplicate_window: dedupWindowMs * NS_PER_MS,
					allow_msg_schedules: true
				})
		);
		// A stream made with other options gets this driver's: they are editable in place, and keeping
		// the old ones would make `capabilities.dedup` report a window the stream does not have.
		const { config } = await jsm.streams.info(stream);
		if (config.duplicate_window !== dedupWindowMs * NS_PER_MS || config.num_replicas !== replicas) {
			await jsm.streams.update(stream, {
				duplicate_window: dedupWindowMs * NS_PER_MS,
				num_replicas: replicas
			});
		}
		const addConsumer = (durable: string, ...filters: string[]) =>
			createIfMissing(
				() => jsm.consumers.info(stream, durable),
				() =>
					jsm.consumers.add(stream, {
						durable_name: durable,
						filter_subjects: filters,
						ack_policy: AckPolicy.Explicit,
						// A group created after a publish must not get the earlier messages.
						deliver_policy: DeliverPolicy.New,
						ack_wait: DEFAULT_LEASE_MS * NS_PER_MS,
						// A delayed nak keeps the message ack-pending on the server, so this limit would count
						// pending retries. The cap of unsettled deliveries is enforced by the client (`fetch`
						// asks for no more than the free slots).
						max_ack_pending: -1,
						max_deliver: -1
					})
			);
		await Promise.all([
			// Under Interest retention a message nobody is interested in is dropped on arrival, and that
			// includes a schedule. This consumer is never read; it only keeps schedules until they fire.
			addConsumer(SCHEDULE_CONSUMER, `${scheduleSubject}.>`),
			...groups.map((group) => addConsumer(escapeName(group), subject, groupSubject(group)))
		]);
	}

	/** `bare` leaves out what the driver itself adds: the server's deduplication and the id header. */
	async function publishOne(message: OutboundMessage, bare = false) {
		assertName('topic', message.topic);
		const { js } = await getClients();
		const { subject, scheduleSubject, groupSubject } = await topicNames(message.topic);
		if (message.body.byteLength > capabilities.maxMessageBytes) {
			throw new RangeError(
				`Message ${message.id} is ${message.body.byteLength} bytes, the limit is ${capabilities.maxMessageBytes}`
			);
		}
		if (message.group !== undefined) assertName('group', message.group);
		const hdrs = natsHeaders();
		for (const [name, value] of Object.entries(message.headers)) {
			const lower = name.toLowerCase();
			// Compared lowercase: the receiving side reads header names lowercase.
			if (lower.startsWith('nats-') || lower === ID_HEADER || lower === CONTENT_TYPE) {
				throw new TypeError(`Header "${name}" is reserved by the NATS driver`);
			}
			if (name === 'content-type') hdrs.set(CONTENT_TYPE, encodeAttribute(value));
			else hdrs.set(name, name.startsWith('ce-') ? encodeAttribute(value) : value);
		}
		if (!bare && message.headers['ce-id'] !== message.id) hdrs.set(ID_HEADER, message.id);

		// A retried publish of the same message or key is dropped by the stream. The prefixes keep
		// the two namespaces apart: a dedupKey can never equal a message id.
		const msgID = message.dedupKey === undefined ? `i:${message.id}` : `k:${message.dedupKey}`;
		const delayMs = (message.notBefore ?? 0) - Date.now();
		if (delayMs > MAX_DELAY_MS) {
			throw new RangeError(`notBefore is ${delayMs} ms away, the limit is ${MAX_DELAY_MS} ms`);
		}
		try {
			if (delayMs > 0) {
				await js.publish(
					`${scheduleSubject}.${crypto.randomUUID().replaceAll('-', '')}`,
					message.body,
					{
						headers: hdrs,
						msgID,
						schedule: { specification: new Date(message.notBefore!), target: subject }
					}
				);
			} else {
				// With no consumer filtering a missing group's subject, Interest retention drops it.
				const target = message.group === undefined ? subject : groupSubject(message.group);
				await js.publish(
					target,
					message.body,
					// An empty header block still takes 12 bytes.
					bare ? (hdrs.keys().length ? { headers: hdrs } : {}) : { headers: hdrs, msgID }
				);
			}
		} catch (error) {
			const reason = error instanceof Error ? error.message : String(error);
			// nats.js reports a subject no stream listens on as "jetstream is not enabled".
			const hint = /not enabled|no responders/i.test(reason)
				? ' (no stream takes it: was the topic created with ensure()?)'
				: /timeout/i.test(reason)
					? ' (the server may have stored it all the same: a second send can deliver it twice unless it has a dedupKey)'
					: '';
			throw new Error(`Publishing to topic "${message.topic}" failed${hint}: ${reason}`, {
				cause: error
			});
		}
	}

	const tooLarge = (error: unknown) =>
		/max_payload/.test(String((error as { cause?: unknown })?.cause ?? error));

	/** The headers as published: lowercase names, no `Nats-*` ones the server added. */
	function readHeaders(msg: JsMsg): { id: string; headers: Headers } {
		let headers: Headers = {};
		try {
			for (const key of msg.headers?.keys() ?? []) {
				const name = key.toLowerCase();
				if (name.startsWith('nats-')) continue;
				const value = msg.headers!.values(key).join(', ');
				headers[name] = name.startsWith('ce-') ? decodeAttribute(value) : value;
			}
		} catch {
			// nats.js parses headers on first read and throws on a name another client wrote with a
			// space or a colon in it. No headers: the core dead-letters the message.
			headers = {};
		}
		// A publisher that follows the binding sends the content type as an attribute; a plain
		// `content-type` header from one that does not is read as well.
		if (headers[CONTENT_TYPE] !== undefined) {
			headers['content-type'] = headers[CONTENT_TYPE];
			delete headers[CONTENT_TYPE];
		}
		const id =
			headers[ID_HEADER] || headers['ce-id'] || `${msg.info.stream}:${msg.info.streamSequence}`;
		delete headers[ID_HEADER];
		return { id, headers };
	}

	async function* consume(sub: Subscription, signal: AbortSignal): AsyncGenerator<Delivery> {
		assertOpen();
		assertName('topic', sub.topic);
		assertName('group', sub.group);
		if (!Number.isInteger(sub.maxInFlight) || sub.maxInFlight < 1) {
			throw new RangeError('maxInFlight must be a positive integer');
		}
		if (sub.leaseMs > MAX_LEASE_MS) {
			throw new RangeError(`leaseMs ${sub.leaseMs} is above the limit of ${MAX_LEASE_MS} ms`);
		}
		const { js, jsm } = await getClients();
		const { stream } = await topicNames(sub.topic);
		const durable = escapeName(sub.group);
		let info;
		try {
			info = await jsm.consumers.info(stream, durable);
		} catch (error) {
			if (isMissing(error)) {
				throw new Error(
					`Group "${sub.group}" of topic "${sub.topic}" does not exist: call ensure()`,
					{
						cause: error
					}
				);
			}
			throw error;
		}
		// AckWait is the lease of the whole group, also of deliveries already out: the last consumer to
		// subscribe sets it, unless it asked to keep the group's.
		const groupLeaseMs = (info.config.ack_wait ?? 0) / NS_PER_MS;
		const leaseMs = (sub.keepGroupLease && groupLeaseMs) || sub.leaseMs;
		if (groupLeaseMs !== leaseMs)
			await jsm.consumers.update(stream, durable, { ack_wait: leaseMs * NS_PER_MS });
		const consumer = await js.consumers.get(stream, durable);

		// Where this driver thinks the server's lease ends. A late settle must not touch the copy the
		// server redelivered after the lease expired: JetStream accepts an ack of an older delivery and
		// it would remove the new one. The margin covers network delay between the server's clock start
		// and ours.
		const margin = Math.min(Math.round(leaseMs / 10), 250);
		type Held = { settled: boolean; release(): Promise<void> };
		const held = new Set<Held>();
		let wake: (() => void) | undefined;
		const changed = () =>
			new Promise<void>((resolve) => {
				wake = resolve;
			});
		const notify = () => {
			const resume = wake;
			wake = undefined;
			resume?.();
		};
		let batch: ConsumerMessages | undefined;
		// The batch being read. Not read with for await: return() at a yield would close it with its
		// remaining messages unacknowledged, held until the lease ends.
		let reading: { batch: ConsumerMessages; messages: AsyncIterator<JsMsg> } | undefined;
		const stopRequested = () => signal.aborted || stopped();
		const onStop = () => {
			void batch?.close().catch(() => {});
			notify();
		};
		const onAbort = () => {
			onStop();
			for (const h of [...held]) void h.release().catch(() => {});
			void connection.flush().catch(() => {});
		};
		signal.addEventListener('abort', onAbort, { once: true });
		closing.signal.addEventListener('abort', onStop, { once: true });

		const deliver = (msg: JsMsg): Delivery => {
			const { id, headers } = readHeaders(msg);
			let leaseUntil = Date.now() + leaseMs - margin;
			const h: Held = { settled: false, release: async () => settle(() => msg.nak()) };
			held.add(h);
			/** Frees the slot once, and runs `action` only while the lease is ours. */
			const settle = async (action: () => Promise<unknown> | void) => {
				if (h.settled) return;
				h.settled = true;
				held.delete(h);
				try {
					if (!stopped() && Date.now() < leaseUntil) await action();
				} finally {
					notify();
				}
			};
			return {
				id,
				headers,
				// A copy: nats.js hands out a view into its read buffer, shared with other messages.
				body: new Uint8Array(msg.data),
				attempt: msg.info.deliveryCount,
				ack: () => settle(() => msg.ackAck()),
				retry: (delayMs) => {
					if (delayMs > MAX_DELAY_MS) {
						return Promise.reject(
							new RangeError(`retry delay ${delayMs} ms is above the limit of ${MAX_DELAY_MS} ms`)
						);
					}
					// The server reads the delay as whole nanoseconds and NAKs at once when it is fractional.
					return settle(() => msg.nak(delayMs > 0 ? Math.ceil(delayMs) : undefined));
				},
				deadLetter: (extra) =>
					settle(async () => {
						// A message another client sent close to max_payload has no room for every header the
						// letter adds: the error text goes first, then the rest, then what the driver adds. The
						// last one is no bigger than the message was, so it always fits.
						const { [LIBRARY_HEADERS.deadLetterError]: _error, ...short } = extra;
						const attempts: Array<[Headers, boolean]> = [
							[extra, false],
							[short, false],
							[{}, false],
							[{}, true]
						];
						for (const [i, [more, bare]] of attempts.entries()) {
							try {
								const letter = {
									id,
									topic: sub.deadLetterTopic,
									headers: { ...headers, ...more },
									body: msg.data,
									// Keyed by the stream entry, not the id: two messages another client sent with the
									// same ce-id would otherwise count as one, and the second would be acked without its
									// letter. A redelivery dead-lettered again is dropped as a duplicate.
									dedupKey: `dl:${msg.info.stream}:${msg.info.streamSequence}`
								};
								await publishOne(letter, bare);
								break;
							} catch (error) {
								if (i === attempts.length - 1 || !tooLarge(error)) throw error;
							}
						}
						// The letter took longer than the lease: the server may have redelivered the message,
						// and this ack would remove the new copy. The redelivery dead-letters it again.
						if (Date.now() < leaseUntil) await msg.ackAck();
					}),
				release: h.release,
				extend: async () => {
					if (h.settled || stopped() || Date.now() >= leaseUntil) return;
					const sent = Date.now();
					msg.working();
					// working() is not confirmed and is queued while the connection is down: the lease counts
					// as extended once the server has answered a ping sent after it.
					await connection.flush();
					leaseUntil = sent + leaseMs - margin;
				}
			};
		};

		try {
			let failures = 0;
			while (!stopRequested()) {
				const free = sub.maxInFlight - held.size;
				if (free <= 0) {
					await changed();
					continue;
				}
				try {
					batch = await consumer.fetch({ max_messages: free, expires: FETCH_EXPIRES_MS });
					if (stopRequested()) void batch.close().catch(() => {});
					reading = { batch, messages: batch[Symbol.asyncIterator]() };
					const { messages } = reading;
					for (let next = await messages.next(); !next.done; next = await messages.next()) {
						if (stopRequested()) {
							// An abort hands back every message the closed batch still holds, not only the first;
							// a plain close leaves them to the lease.
							if (!signal.aborted) break;
							next.value.nak();
							continue;
						}
						yield deliver(next.value);
					}
					reading = undefined;
					// A pull that worked, even an empty one, ends a run of failures.
					failures = 0;
				} catch (error) {
					if (stopRequested()) break;
					if (isMissing(error) || ++failures >= MAX_PULL_FAILURES) throw error;
					await sleep(250 * failures);
				} finally {
					batch = undefined;
				}
			}
		} finally {
			signal.removeEventListener('abort', onAbort);
			closing.signal.removeEventListener('abort', onStop);
			// Aborting hands the deliveries back; a plain close leaves them to the lease.
			if (signal.aborted) {
				onAbort();
				// Left at a yield by return(): the rest of the batch goes back too.
				if (reading) {
					const { batch, messages } = reading;
					try {
						// Not awaited: close() resolves only once the iteration below has ended.
						void batch.close().catch(() => {});
						for (let next = await messages.next(); !next.done; next = await messages.next()) {
							next.value.nak();
						}
					} catch {}
					await connection.flush().catch(() => {});
				}
			}
		}
	}

	return {
		name: 'nats',
		capabilities,

		async ensure(topology: Topology) {
			assertOpen();
			await Promise.all(
				topology.topics.map(async ({ name, groups }) => {
					assertName('topic', name);
					for (const group of groups) assertName('group', group);
					await ensureTopic(name, groups);
					await Promise.all(
						groups
							.filter((group) => group !== DEAD_LETTER_GROUP)
							.map((group) => ensureTopic(deadLetterTopic(name, group), [DEAD_LETTER_GROUP]))
					);
				})
			);
		},

		async publish(messages) {
			assertOpen();
			await Promise.all(messages.map((message) => publishOne(message)));
		},

		consume,

		async describe(topic: string, group?: string): Promise<ChannelDescription> {
			assertName('topic', topic);
			if (group !== undefined) assertName('group', group);
			const { stream, subject, groupSubject } = await topicNames(topic);
			return {
				protocol: 'nats',
				address: subject,
				headerName: (name) => (name === 'content-type' ? CONTENT_TYPE : name),
				channel: { 'x-nats-stream': stream },
				...(group !== undefined && {
					receive: {
						'x-nats-consumer': {
							name: escapeName(group),
							filterSubjects: [subject, groupSubject(group)]
						}
					}
				})
			};
		},

		async stats(topic: string, group: string): Promise<QueueStats> {
			assertName('topic', topic);
			assertName('group', group);
			const { jsm } = await getClients();
			const { stream } = await topicNames(topic);
			const [consumer, schedules] = await Promise.all([
				jsm.consumers.info(stream, escapeName(group)),
				jsm.consumers.info(stream, SCHEDULE_CONSUMER)
			]);
			// `inFlight` also counts retries waiting out a delay, `delayed` only scheduled messages.
			return {
				waiting: consumer.num_pending,
				inFlight: consumer.num_ack_pending,
				delayed: schedules.num_pending
			};
		},

		async close() {
			closing.abort();
		}
	};
}
