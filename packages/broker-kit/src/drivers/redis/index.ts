/**
 * Redis Streams driver. Needs Redis 8.4+ (`XREADGROUP ... CLAIM`, `XACKDEL`).
 *
 * Layout per topic, all keys under one hash tag `{topic}`:
 * - `<prefix>:{topic}:stream` — the topic stream, one consumer group per group;
 * - `<prefix>:{topic}:g:<group>:stream` — the group's private stream (retries and delayed
 *   messages that are due), read by a consumer group of the same name;
 * - `<prefix>:{topic}:g:<group>:delayed` — the group's sorted set of retries and `notBefore`
 *   messages, scored by due time;
 * - `<prefix>:{topic}:delayed:<uuid>` — a `notBefore` message waiting for several groups, stored
 *   once and deleted when the last group has moved it;
 * - `<prefix>:{topic}:g:<group>:shared` — the group's sorted set of keys of such messages, apart from
 *   `delayed`: a consumer of version 0.1 would take a key there for a message and lose it;
 * - `<prefix>:{topic}:g:<group>:lease` — the `leaseMs` of the group's last consumer, for a reader
 *   with `keepGroupLease`;
 * - `<prefix>:{topic}:dedup:<key>` — dedup markers with a TTL.
 *
 * On a Redis Cluster a dead-letter topic's keys carry its source topic's hash tag instead,
 * `<prefix>:{source}:<dead-letter topic>:...`, so that `deadLetter` stays one script. The source
 * comes from the name: group names have no dots, so `<topic>.<group>.dlq` splits back.
 *
 * Redis has no lease timer, redelivery, delay or dead letters; consume loops emulate them.
 *
 * @module broker-kit/redis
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
import { safeHeaders } from '../../message.ts';
import { assertDurationOption } from '../options.ts';

type Argument = string | Uint8Array;

/** The part of a node-redis v6 client the driver uses. */
export type RedisClient = {
	sendCommand<T = unknown>(
		args: ReadonlyArray<string | Uint8Array>,
		options?: { typeMapping?: Record<number, unknown> }
	): Promise<T>;
	duplicate(): RedisConnection;
	/** False once the client is closed; node-redis closes it for good when reconnecting gives up. */
	readonly isOpen?: boolean;
};

/** The part of a node-redis v6 cluster client (`createCluster`) the driver uses. */
export type RedisClusterClient = {
	sendCommand<T = unknown>(
		firstKey: string | Uint8Array | undefined,
		isReadonly: boolean | undefined,
		args: ReadonlyArray<string | Uint8Array>
	): Promise<T>;
	/** The primary that serves the key's slot; the driver reads from it over a `duplicate()`. */
	getNodeClientForKey(key: string): Promise<RedisClient>;
	/** False once the client is closed. */
	readonly isOpen?: boolean;
};

/** A connection the driver opens itself with `duplicate()`. */
export type RedisConnection = RedisClient & {
	connect(): Promise<unknown>;
	close(): Promise<void>;
	destroy(): void;
	on(event: 'error', listener: (error: unknown) => void): unknown;
};

/** Options of `redis(...)`. */
export type RedisOptions = {
	/** A connected node-redis client (`createClient`) or cluster client (`createCluster`). The driver never closes it. */
	client: RedisClient | RedisClusterClient;
	/** Key prefix. Default `bk`. */
	prefix?: string;
	/** Longest a consumer waits before checking for expired leases and due messages, ms. Default 1000. */
	pollIntervalMs?: number;
	/** Deduplication window for `dedupKey`, ms. Default 100 000. */
	dedupWindowMs?: number;
	/**
	 * Another layout for entries of topic streams, to share a topic with programs that write or read
	 * their own (FastStream, Watermill). Default: broker-kit's fields `id`, `headers`, `body`.
	 */
	entryFormat?: RedisEntryFormat;
};

/** A message as {@link RedisEntryFormat} encodes and decodes it. */
export type RedisEntryMessage = {
	/** The message id, `ce-id`. */
	id: string;
	/** The CloudEvents headers (`ce-*`, `content-type`, `traceparent`). */
	headers: Headers;
	/** The body. */
	body: Uint8Array;
};

/**
 * How messages are laid out in the entries of topic streams. It applies where a topic stream meets
 * other programs: entries `publish` adds to a topic's stream, and entries consumers read from it.
 * The group's own stream, delayed messages and dead-letter topics keep broker-kit's layout.
 *
 * Every broker-kit service that writes to a topic needs the same format for it, so both functions
 * get the topic's name and can pick a layout per topic.
 */
export type RedisEntryFormat = {
	/** The fields of the entry `publish` adds to `topic`'s stream; at least one. */
	encode(topic: string, message: RedisEntryMessage): Record<string, string | Uint8Array>;
	/**
	 * The message in an entry read from `topic`'s stream, or `undefined` when the entry is not in
	 * this layout: the driver then reads it as broker-kit's own. An entry neither layout reads, or
	 * one whose headers lack the CloudEvents attributes, is dead-lettered as `invalid-message`. A
	 * `decode` that throws, or returns no string `id` or no `Uint8Array` body, counts as
	 * `undefined`; header values that are not strings are dropped.
	 */
	decode(topic: string, fields: ReadonlyMap<string, Uint8Array>): RedisEntryMessage | undefined;
};

// node-redis encodes arguments and decodes binary replies only as Node's Buffer, so the driver
// takes it from the runtime that runs the client (Node, Bun, Deno all have it).
type BufferClass = { from(data: ArrayBufferLike, offset: number, length: number): Uint8Array };
const nodeBuffer = () => (globalThis as unknown as { Buffer: BufferClass }).Buffer;
const bytes = (data: Uint8Array) =>
	nodeBuffer().from(data.buffer, data.byteOffset, data.byteLength);

/** RESP blob strings as Buffer (bodies are binary), RESP3 maps as flat arrays like RESP2. */
const BINARY = () => ({ typeMapping: { 36: nodeBuffer(), 37: Array } });

const MAX_MESSAGE_BYTES = 16 * 1024 * 1024;
/** The consumer that holds released entries until a read claims them; real consumers are UUIDs. */
const RELEASED = 'released';
const CLIENT_CLOSED =
	'The Redis client passed to the driver is closed; node-redis closes it for good when its reconnectStrategy gives up (see "Dead connections" in the Redis driver docs)';
/** Due messages moved per mover call; the loop calls again at once when the batch was full. */
const MOVE_BATCH = 100;

const encoder = new TextEncoder();
const decoder = new TextDecoder();

// Every settle checks that this consumer still owns this delivery: the entry is in the group's
// PEL, held by the same consumer, with the delivery counter it had when it was handed out. A
// reclaim (by anyone, this consumer included) or a release changes one of them.
const SETTLE = `
local stream, group, id, consumer, count, action = KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5]
local p = redis.call('XPENDING', stream, group, id, id, 1)[1]
if not p or p[2] ~= consumer or p[4] ~= tonumber(count) then return 0 end
if action == 'extend' then
	redis.call('XCLAIM', stream, group, consumer, 0, id, 'JUSTID')
	return 1
end
if action == 'release' then
	-- XNACK without its 8.8 requirement: delivered at time 0, the entry is idle for as long as the
	-- Redis clock reads, longer than any lease the core accepts, so the next read of any consumer
	-- claims it before expired leases. Not IDLE: Redis turns an idle time beyond its clock into 0.
	-- FAIL keeps the counter (the next read makes it +1), SILENT undoes this read.
	local n = tonumber(count)
	if ARGV[6] == 'SILENT' then n = n - 1 end
	redis.call('XCLAIM', stream, group, '${RELEASED}', 0, id, 'TIME', 0, 'RETRYCOUNT', n, 'JUSTID')
	return 1
end
-- The message comes from the consumer, already decoded: an entry of a topic stream may be in
-- another layout (entryFormat), and what follows is in broker-kit's own.
if action == 'retry' then
	local t = redis.call('TIME')
	local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
	redis.call('ZADD', KEYS[2], now + tonumber(ARGV[6]), cmsgpack.pack({ARGV[7], ARGV[9], ARGV[10], ARGV[11], tonumber(ARGV[8])}))
elseif action == 'dead' then
	-- A deleted dead-letter stream comes back as ensure creates it, so the letter is not lost.
	if redis.call('EXISTS', KEYS[2]) == 0 then
		redis.call('XGROUP', 'CREATE', KEYS[2], ARGV[7], '0', 'MKSTREAM')
	end
	redis.call('XADD', KEYS[2], '*', 'id', ARGV[8], 'headers', ARGV[6], 'body', ARGV[9])
end
redis.call('XACKDEL', stream, group, 'ACKED', 'IDS', 1, id)
return 1
`;

// Moves due entries of one group's sorted sets into its private stream; returns ms until the next
// one is due, 0 to call again at once, -1 when nothing is scheduled. KEYS[1] holds whole messages,
// KEYS[3] the keys of messages stored once for several groups (see PUBLISH).
const MOVE = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZRANGE', KEYS[1], '-inf', now, 'BYSCORE', 'LIMIT', 0, ${MOVE_BATCH})
for _, member in ipairs(due) do
	local e = cmsgpack.unpack(member)
	redis.call('XADD', KEYS[2], '*', 'id', e[2] or '', 'headers', e[3] or '{}', 'body', e[4] or '', 'attempt', e[5] or 0)
	redis.call('ZREM', KEYS[1], member)
end
local shared = redis.call('ZRANGE', KEYS[3], '-inf', now, 'BYSCORE', 'LIMIT', 0, ${MOVE_BATCH})
for _, key in ipairs(shared) do
	local m = redis.call('HMGET', key, 'id', 'headers', 'body')
	if m[1] then
		redis.call('XADD', KEYS[2], '*', 'id', m[1], 'headers', m[2], 'body', m[3], 'attempt', 0)
		-- The last group to move the message deletes it.
		if redis.call('HINCRBY', key, 'left', -1) <= 0 then redis.call('DEL', key) end
	end
	redis.call('ZREM', KEYS[3], key)
end
if #due == ${MOVE_BATCH} or #shared == ${MOVE_BATCH} then return 0 end
local wait = -1
for _, set in ipairs({KEYS[1], KEYS[3]}) do
	local next = redis.call('ZRANGE', set, 0, 0, 'WITHSCORES')
	if next[2] then
		local ms = math.max(tonumber(next[2]) - now, 1)
		if wait < 0 or ms < wait then wait = ms end
	end
end
return wait
`;

// One message; -1 when the topic's stream does not exist (never ensured, or lost with the server's
// data), so the driver fails instead of dropping it. Groups are read here, atomically with the
// write, so the message reaches exactly the groups that exist now. A message with a group (ARGV[9])
// goes to that group alone, and to nothing when that group does not exist; dedup applies as usual.
//
// A delayed message (ARGV[4], its due time) waits for every broker-kit group: one with a private
// stream, since a group of another program would never read its set. For one group it goes whole
// into the group's `delayed` set; for more it is stored once, in a hash whose key goes into each
// group's `shared` set. These keys are built from
// ARGV[1], which carries the topic's hash tag, because the groups are only known here; a script
// without a shebang may touch undeclared keys of the declared keys' slot on a cluster.
//
// ARGV[10] on are the fields of the topic stream's entry when entryFormat encodes them; then
// ARGV[7] and ARGV[8] are empty. Every other key keeps broker-kit's layout.
const PUBLISH = `
if redis.call('EXISTS', KEYS[1]) == 0 then return -1 end
local groups = {}
if ARGV[9] ~= '' then
	if redis.call('EXISTS', KEYS[3]) == 0 then return 0 end
	groups[1] = ARGV[9]
else
	for _, g in ipairs(redis.call('XINFO', 'GROUPS', KEYS[1])) do groups[#groups + 1] = g[2] end
end
if #groups == 0 then return 0 end
if ARGV[2] == '1' and not redis.call('SET', KEYS[2], '1', 'NX', 'PX', ARGV[3]) then return 0 end
if ARGV[4] ~= '' then
	local own = {}
	for _, g in ipairs(groups) do
		local base = ARGV[1] .. ':g:' .. g
		if redis.call('EXISTS', base .. ':stream') == 1 then own[#own + 1] = base end
	end
	if #own == 1 then
		redis.call('ZADD', own[1] .. ':delayed', tonumber(ARGV[4]), cmsgpack.pack({ARGV[5], ARGV[6], ARGV[7], ARGV[8], 0}))
	elseif #own > 1 then
		local key = ARGV[1] .. ':delayed:' .. ARGV[5]
		redis.call('HSET', key, 'id', ARGV[6], 'headers', ARGV[7], 'body', ARGV[8], 'left', #own)
		for _, base in ipairs(own) do redis.call('ZADD', base .. ':shared', tonumber(ARGV[4]), key) end
	end
elseif ARGV[9] ~= '' then
	redis.call('XADD', KEYS[3], '*', 'id', ARGV[6], 'headers', ARGV[7], 'body', ARGV[8], 'attempt', 0)
elseif #ARGV > 9 then
	redis.call('XADD', KEYS[1], '*', unpack(ARGV, 10))
else
	redis.call('XADD', KEYS[1], '*', 'id', ARGV[6], 'headers', ARGV[7], 'body', ARGV[8])
end
return 1
`;

// An empty stream for a topic that has no group yet, so that publish can tell it from a lost one.
const TOPIC = `
if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('XADD', KEYS[1], 'MAXLEN', '0', '*', 'x', '') end
return 1
`;

const STATS = `
local function part(key, group)
	if redis.call('EXISTS', key) == 0 then return 0, 0 end
	for _, g in ipairs(redis.call('XINFO', 'GROUPS', key)) do
		local m = {}
		for i = 1, #g, 2 do m[g[i]] = g[i + 1] end
		if m.name == group then
			local lag = m.lag
			if not lag then
				-- Counted in pages: one XRANGE of a long stream would hold every body in memory at once.
				lag = 0
				local from = '(' .. m['last-delivered-id']
				repeat
					local page = redis.call('XRANGE', key, from, '+', 'COUNT', 1000)
					lag = lag + #page
					if #page > 0 then from = '(' .. page[#page][1] end
				until #page < 1000
			end
			local s = redis.call('XPENDING', key, group)
			local owned = 0
			-- Entries of the placeholder consumer were released: they are waiting, not in flight.
			if s[4] then
				for _, c in ipairs(s[4]) do
					if c[1] ~= '${RELEASED}' then owned = owned + tonumber(c[2]) end
				end
			end
			return lag + s[1] - owned, owned
		end
	end
	return 0, 0
end
local w1, f1 = part(KEYS[1], ARGV[1])
local w2, f2 = part(KEYS[2], ARGV[1])
return {w1 + w2, f1 + f2, redis.call('ZCARD', KEYS[3]) + redis.call('ZCARD', KEYS[4])}
`;

const FORGET_CONSUMER = `
for _, k in ipairs(KEYS) do
	if #redis.call('XPENDING', k, ARGV[1], '-', '+', 1, ARGV[2]) > 0 then return 0 end
end
for _, k in ipairs(KEYS) do redis.call('XGROUP', 'DELCONSUMER', k, ARGV[1], ARGV[2]) end
return 1
`;

async function sha1(source: string): Promise<string> {
	const digest = await crypto.subtle.digest('SHA-1', encoder.encode(source));
	return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

const errorText = (error: unknown) => (error instanceof Error ? error.message : String(error));

/** A stream entry as XREADGROUP ... CLAIM returns it. */
type Entry = { stream: string; id: string; fields: Map<string, Uint8Array> | null; count: number };

/** Normalizes RESP2 `[[key, entries]...]` and RESP3-as-array `[key, entries, ...]` replies. */
function parseRead(reply: unknown): Entry[] {
	if (!Array.isArray(reply)) return [];
	const pairs: Array<[unknown, unknown]> = Array.isArray(reply[0])
		? (reply as Array<[unknown, unknown]>)
		: Array.from({ length: reply.length / 2 }, (_, i) => [reply[2 * i], reply[2 * i + 1]]);
	const entries: Entry[] = [];
	for (const [key, list] of pairs) {
		const stream = decoder.decode(key as Uint8Array);
		for (const raw of list as Array<[Uint8Array, Uint8Array[] | null, number, number]>) {
			const [id, flat, , count] = raw;
			let fields: Map<string, Uint8Array> | null = null;
			if (flat) {
				fields = new Map();
				for (let i = 0; i < flat.length; i += 2) {
					fields.set(decoder.decode(flat[i]), flat[i + 1]!);
				}
			}
			// The reply carries the counter from before this read; XPENDING now shows one more.
			entries.push({ stream, id: decoder.decode(id), fields, count: Number(count) + 1 });
		}
	}
	return entries;
}

/**
 * Creates the Redis Streams driver over a connected node-redis client or cluster client (Redis 8.4 or
 * newer): a stream per topic and a consumer group per group.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/drivers/redis.ts#redis-setup -->
 * ```ts
 * import { createClient } from 'redis';
 * import { redis } from 'broker-kit/redis';
 *
 * const client = createClient({ url: 'redis://localhost:6379' });
 * client.on('error', (error) => console.error(error));
 * await client.connect();
 *
 * const driver = redis({ client });
 * ```
 */
export function redis(options: RedisOptions): Driver {
	const {
		client,
		prefix = 'bk',
		pollIntervalMs = 1000,
		dedupWindowMs = 100_000,
		entryFormat
	} = options;
	assertDurationOption('pollIntervalMs', pollIntervalMs);
	assertDurationOption('dedupWindowMs', dedupWindowMs);
	// No braces: a `{` in the prefix would take the place of the topic's hash tag on a cluster.
	if (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,31}$/.test(prefix)) {
		throw new TypeError(
			`Invalid prefix "${prefix}": use up to 32 letters, digits, ".", "_", ":" and "-", starting with a letter or digit`
		);
	}
	const capabilities: Capabilities = {
		maxDelayMs: Infinity,
		// CLAIM's min-idle-time is a 64-bit ms value and nothing in Redis expires a PEL entry.
		lease: { kind: 'timer', maxMs: Infinity, extend: true },
		dedup: { windowMs: dedupWindowMs },
		confirm: 'accepted',
		maxMessageBytes: MAX_MESSAGE_BYTES
	};

	const cluster = 'getNodeClientForKey' in client ? client : undefined;
	/** Every command but the blocking read goes through here; on a cluster `key` routes it. */
	const send = <T>(key: string, args: Argument[]): Promise<T> =>
		cluster
			? cluster.sendCommand<T>(key, false, args)
			: (client as RedisClient).sendCommand<T>(args);

	// Hash tag per topic. Standalone: the topic itself. Cluster: a dead-letter topic takes its
	// source topic's tag, found by splitting the name (group names have no dots). A topic of your
	// own that happens to look like one is only placed on its "source" topic's shard.
	const tagOf = (topic: string): string => {
		const source = cluster && /^(.+)\.[a-z0-9_-]+\.dlq$/.exec(topic)?.[1];
		return source ? tagOf(source) : topic;
	};
	/** Prefix of every key of a topic. */
	const base = (topic: string) => {
		const tag = tagOf(topic);
		return tag === topic ? `${prefix}:{${topic}}` : `${prefix}:{${tag}}:${topic}`;
	};
	const topicStream = (b: string) => `${b}:stream`;
	const groupStream = (b: string, group: string) => `${b}:g:${group}:stream`;
	const delayedSet = (b: string, group: string) => `${b}:g:${group}:delayed`;
	const sharedSet = (b: string, group: string) => `${b}:g:${group}:shared`;

	const script = (source: string) => {
		let sha: Promise<string> | undefined;
		return async <T>(keys: string[], args: Argument[]): Promise<T> => {
			sha ??= sha1(source);
			const tail = [String(keys.length), ...keys, ...args];
			try {
				return await send<T>(keys[0]!, ['EVALSHA', await sha, ...tail]);
			} catch (error) {
				if (!errorText(error).startsWith('NOSCRIPT')) throw error;
				return send<T>(keys[0]!, ['EVAL', source, ...tail]);
			}
		};
	};
	const settleScript = script(SETTLE);
	const moveScript = script(MOVE);
	const publishScript = script(PUBLISH);
	const statsScript = script(STATS);
	const topicScript = script(TOPIC);
	const forgetScript = script(FORGET_CONSUMER);

	/**
	 * The topic stream entry's fields in entryFormat's layout; none for broker-kit's own, and none
	 * for a message that never reaches the topic stream: one for a single group goes to that group's
	 * stream, a delayed one to the groups' sorted sets.
	 */
	const entryFields = (message: OutboundMessage, delayed: boolean): Argument[] => {
		if (!entryFormat || message.group !== undefined || delayed) return [];
		const { id, headers, body } = message;
		const fields = Object.entries(entryFormat.encode(message.topic, { id, headers, body }));
		if (!fields.length) {
			throw new TypeError(`entryFormat.encode gave no fields for message ${id}`);
		}
		return fields.flatMap(([name, value]) => [
			name,
			typeof value === 'string' ? value : bytes(value)
		]);
	};

	/** Running consume loops, so that `close` can stop them. */
	const loops = new Set<{ reader: RedisConnection; nudge: () => void }>();
	let closed = false;

	const assertOpen = () => {
		if (closed) throw new Error('redis driver is closed');
	};

	const createGroup = async (key: string, group: string, from: '$' | '0') => {
		try {
			await send(key, ['XGROUP', 'CREATE', key, group, from, 'MKSTREAM']);
		} catch (error) {
			if (!errorText(error).startsWith('BUSYGROUP')) throw error;
		}
	};

	const declare = async (b: string, group: string) => {
		await createGroup(topicStream(b), group, '$');
		await createGroup(groupStream(b, group), group, '0');
	};

	async function* consume(sub: Subscription, signal: AbortSignal): AsyncGenerator<Delivery> {
		assertOpen();
		const { topic, group } = sub;
		assertName('topic', topic);
		assertName('group', group);
		const b = base(topic);
		const streams = [topicStream(b), groupStream(b, group)];
		const delayed = delayedSet(b, group);
		/** Resolved on first use: a subscription to a dead-letter topic itself never dead-letters. */
		const deadLetters = async () => {
			if (cluster && tagOf(sub.deadLetterTopic) !== tagOf(topic)) {
				throw new Error(
					`Dead-letter topic "${sub.deadLetterTopic}" is not a dead-letter topic of "${topic}", so it is on another shard`
				);
			}
			return topicStream(base(sub.deadLetterTopic));
		};
		let leaseMs = String(Math.min(Math.max(Math.ceil(sub.leaseMs), 0), Number.MAX_SAFE_INTEGER));
		// CLAIM takes whatever was idle for the reader's own lease, also from a consumer with a longer
		// one. So consumers leave theirs here for a reader that must not do that.
		const leaseKey = `${b}:g:${group}:lease`;
		if (sub.keepGroupLease) {
			leaseMs = (await send<string | null>(leaseKey, ['GET', leaseKey])) ?? leaseMs;
		} else {
			await send(leaseKey, ['SET', leaseKey, leaseMs]);
		}
		const consumer = crypto.randomUUID();

		// On a cluster the reader is a plain connection to the primary of the topic's slot.
		const node = cluster ? await cluster.getNodeClientForKey(streams[0]!) : (client as RedisClient);
		const reader = node.duplicate();
		// Failures surface as rejected commands; without a listener node-redis would crash the process.
		reader.on('error', () => {});
		let readerId: string;
		try {
			await reader.connect();
			readerId = String(await reader.sendCommand<number>(['CLIENT', 'ID']));
		} catch (error) {
			reader.destroy();
			throw error;
		}
		// close() ran while the reader connected: it never saw this loop, so nothing else ends it.
		if (closed) {
			reader.destroy();
			return;
		}

		type Held = { settled: boolean };
		const held = new Set<Held>();
		const work = new Set<Promise<unknown>>();
		let wake: (() => void) | undefined;
		const nudge = () => wake?.();
		const loop = { reader, nudge };
		loops.add(loop);

		/** Ends this loop's blocking read early: after a release or retry, or on abort. */
		const unblock = () => {
			if (!closed) void node.sendCommand(['CLIENT', 'UNBLOCK', readerId]).catch(() => {});
		};
		const track = <T>(promise: Promise<T>) => {
			work.add(promise);
			void promise.finally(() => work.delete(promise)).catch(() => {});
			return promise;
		};
		const run = (entry: Entry, action: string, keys: string[], ...args: Argument[]) =>
			settleScript(
				[entry.stream, ...keys],
				[group, entry.id, consumer, String(entry.count), action, ...args]
			);

		const settle = async (h: Held, action: () => Promise<unknown>) => {
			if (h.settled) return;
			h.settled = true;
			held.delete(h);
			nudge();
			if (closed) return;
			await track(action());
		};

		const releases = new Set<() => Promise<void>>();
		const onAbort = () => {
			for (const release of [...releases]) void track(release()).catch(() => {});
			nudge();
			unblock();
		};

		/** An entry's message: in entryFormat's layout on the topic stream if it reads it, else broker-kit's. */
		const read = (entry: Entry, fields: Map<string, Uint8Array>) => {
			// A dead-letter topic's stream is written by the driver only, in its own layout.
			if (entryFormat && entry.stream === streams[0] && sub.group !== DEAD_LETTER_GROUP) {
				let decoded: RedisEntryMessage | undefined;
				try {
					decoded = entryFormat.decode(topic, fields);
				} catch {}
				// The format is user code: a result without a string id or a byte body counts as none.
				if (typeof decoded?.id === 'string' && decoded.body instanceof Uint8Array) {
					const headers = safeHeaders(decoded.headers);
					return {
						id: decoded.id,
						headers,
						body: decoded.body,
						attempt: 0,
						rawHeaders: JSON.stringify(headers)
					};
				}
			}
			const rawHeaders = decoder.decode(fields.get('headers') ?? new Uint8Array());
			// An entry another program wrote may have no headers, or broken ones: the core dead-letters it.
			let headers: Headers = {};
			try {
				headers = safeHeaders(JSON.parse(rawHeaders));
			} catch {}
			const body = fields.get('body') ?? new Uint8Array();
			return {
				id: decoder.decode(fields.get('id')),
				headers,
				// A copy: node-redis hands out views into its read buffer, shared with other replies.
				body: new Uint8Array(body),
				attempt: Number(decoder.decode(fields.get('attempt') ?? new Uint8Array()) || 0),
				rawHeaders
			};
		};

		const deliver = (entry: Entry, fields: Map<string, Uint8Array>): Delivery => {
			const h: Held = { settled: false };
			held.add(h);
			const message = read(entry, fields);
			const { headers, body } = message;
			const attempt = message.attempt + entry.count;
			const release = () =>
				settle(h, async () => {
					await run(entry, 'release', [], 'FAIL');
					unblock();
				});
			releases.add(release);
			const done =
				<A extends unknown[]>(fn: (...args: A) => Promise<void>) =>
				async (...args: A) => {
					releases.delete(release);
					await fn(...args);
				};
			return {
				id: message.id,
				headers,
				body,
				attempt,
				ack: done(() => settle(h, () => run(entry, 'ack', []))),
				retry: done((delayMs: number) =>
					delayMs > 0
						? settle(h, async () => {
								const ms = String(Math.min(Math.ceil(delayMs), Number.MAX_SAFE_INTEGER));
								await run(
									entry,
									'retry',
									[delayed],
									ms,
									crypto.randomUUID(),
									String(attempt),
									message.id,
									message.rawHeaders,
									bytes(body)
								);
								unblock();
							})
						: release()
				),
				deadLetter: done((extra: Headers) =>
					settle(h, async () =>
						run(
							entry,
							'dead',
							[await deadLetters()],
							JSON.stringify({ ...headers, ...extra }),
							DEAD_LETTER_GROUP,
							message.id,
							bytes(body)
						)
					)
				),
				release: done(release),
				extend: async () => {
					if (h.settled || closed) return;
					await track(run(entry, 'extend', []));
				}
			};
		};

		signal.addEventListener('abort', onAbort, { once: true });
		// Entries of the last read not yet yielded: return() at a yield skips them, so finally frees them.
		let undelivered: Array<{ entry: Entry; fields: Map<string, Uint8Array> }> = [];
		try {
			while (!signal.aborted && !closed) {
				// A client closed for good may queue commands forever instead of failing them: fail
				// here, so the core reports it and retries instead of the consumer going quiet.
				if (client.isOpen === false) throw new Error(CLIENT_CLOSED);
				const free = sub.maxInFlight - held.size;
				if (free <= 0) {
					await new Promise<void>((resolve) => (wake = resolve));
					wake = undefined;
					continue;
				}
				const nextDue = await moveScript<number>([delayed, streams[1]!, sharedSet(b, group)], []);
				if (nextDue === 0) continue;
				if (signal.aborted || closed) break;
				const block = nextDue < 0 ? pollIntervalMs : Math.min(nextDue, pollIntervalMs);
				let reply: unknown;
				try {
					reply = await reader.sendCommand(
						[
							'XREADGROUP',
							'GROUP',
							group,
							consumer,
							'COUNT',
							String(free),
							'BLOCK',
							String(Math.max(Math.ceil(block), 1)),
							'CLAIM',
							leaseMs,
							'STREAMS',
							...streams,
							'>',
							'>'
						],
						BINARY()
					);
				} catch (error) {
					if (closed || signal.aborted) break;
					throw error;
				}
				// COUNT applies per stream, so a read can return more than the free slots. The rest go
				// back before the first yield: while the core handles a delivery, entries held here would
				// sit unextended in the PEL until their lease lets another consumer claim them.
				const ready: Array<{ entry: Entry; fields: Map<string, Uint8Array> }> = [];
				for (const entry of parseRead(reply)) {
					// The entry's payload was deleted (trimmed by hand): nothing to deliver.
					if (!entry.fields) {
						await send(entry.stream, ['XACK', entry.stream, group, entry.id]);
					} else if (ready.length < free && !signal.aborted && !closed) {
						ready.push({ entry, fields: entry.fields });
					} else if (!closed) {
						// Back as if never read: SILENT undoes the counter.
						await track(run(entry, 'release', [], 'SILENT'));
					}
				}
				undelivered = ready;
				while (undelivered.length) {
					const { entry, fields } = undelivered.shift()!;
					if (closed) continue;
					// Stopped while an earlier entry of this read was out.
					if (signal.aborted) {
						await track(run(entry, 'release', [], 'SILENT'));
						continue;
					}
					yield deliver(entry, fields);
				}
			}
		} catch (error) {
			// Closed while a command was on its way: say why, not node-redis's "client is closed".
			if (client.isOpen === false && !closed && !signal.aborted) {
				throw new Error(CLIENT_CLOSED, { cause: error });
			}
			throw error;
		} finally {
			signal.removeEventListener('abort', onAbort);
			loops.delete(loop);
			if (signal.aborted && !closed) onAbort();
			if (!closed) {
				for (const { entry } of undelivered.splice(0)) {
					void track(run(entry, 'release', [], 'SILENT')).catch(() => {});
				}
			}
			await Promise.allSettled([...work]);
			if (!closed) {
				await forgetScript(streams, [group, consumer]).catch(() => {});
				// Not close(): on a connection that is reconnecting, node-redis 6 never resolves it, so a
				// consumer whose read failed with the broker would hang here instead of reporting the error.
				reader.destroy();
			}
		}
	}

	return {
		name: 'redis',
		capabilities,

		async ensure(topology: Topology) {
			assertOpen();
			for (const { name, groups } of topology.topics) {
				assertName('topic', name);
				const b = base(name);
				if (!groups.length) await topicScript([topicStream(b)], []);
				for (const group of groups) {
					assertName('group', group);
					await declare(b, group);
					if (group === DEAD_LETTER_GROUP) continue;
					await declare(base(deadLetterTopic(name, group)), DEAD_LETTER_GROUP);
				}
			}
		},

		async publish(messages: OutboundMessage[]) {
			assertOpen();
			const encoded = messages.map((message) => {
				assertName('topic', message.topic);
				if (message.group !== undefined) assertName('group', message.group);
				const headers = JSON.stringify(message.headers);
				const size = message.body.byteLength + encoder.encode(headers).byteLength;
				if (size > MAX_MESSAGE_BYTES) {
					throw new RangeError(
						`Message ${message.id} is ${size} bytes with headers, the limit is ${MAX_MESSAGE_BYTES}`
					);
				}
				// Decided by this clock, like every driver's delays. One due already by the server's clock
				// waits in the sorted set until the next consumer loop moves it, at most pollIntervalMs.
				const delayed = message.notBefore !== undefined && message.notBefore > Date.now();
				return { message, headers, delayed, fields: entryFields(message, delayed) };
			});
			// One script per message, pipelined on the client's connection in batch order.
			const results = await Promise.all(
				encoded.map(({ message, headers, delayed, fields }) => {
					const b = base(message.topic);
					const stream = topicStream(b);
					return publishScript(
						[
							stream,
							message.dedupKey === undefined ? stream : `${b}:dedup:${message.dedupKey}`,
							message.group === undefined ? stream : groupStream(b, message.group)
						],
						[
							b,
							message.dedupKey === undefined ? '0' : '1',
							String(dedupWindowMs),
							delayed ? String(Math.ceil(message.notBefore!)) : '',
							crypto.randomUUID(),
							message.id,
							// With entryFormat's fields the message travels once, in them.
							fields.length ? '' : headers,
							fields.length ? '' : bytes(message.body),
							message.group ?? '',
							...fields
						]
					);
				})
			);
			const missing = encoded.find((_, i) => Number(results[i]) === -1);
			if (missing) {
				throw new Error(
					`Publishing to topic "${missing.message.topic}" failed: its stream does not exist (was it created with ensure(), or did the server lose its data?)`
				);
			}
		},

		consume,

		async describe(topic: string, group?: string): Promise<ChannelDescription> {
			assertName('topic', topic);
			if (group !== undefined) assertName('group', group);
			const b = base(topic);
			return {
				protocol: 'redis',
				// The braces are the Redis Cluster hash tag, not an AsyncAPI channel parameter.
				address: topicStream(b),
				...(group !== undefined && {
					receive: {
						'x-redis-group': { name: group, streams: [topicStream(b), groupStream(b, group)] }
					}
				})
			};
		},

		async stats(topic: string, group: string): Promise<QueueStats> {
			assertOpen();
			assertName('topic', topic);
			assertName('group', group);
			const b = base(topic);
			const [waiting, inFlight, delayed] = await statsScript<number[]>(
				[topicStream(b), groupStream(b, group), delayedSet(b, group), sharedSet(b, group)],
				[group]
			);
			return { waiting: Number(waiting), inFlight: Number(inFlight), delayed: Number(delayed) };
		},

		async close() {
			closed = true;
			for (const loop of [...loops]) {
				// Like a crash: deliveries this loop holds come back after their lease.
				loop.reader.destroy();
				loop.nudge();
			}
			loops.clear();
		}
	};
}
