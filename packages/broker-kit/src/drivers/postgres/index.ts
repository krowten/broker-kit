/**
 * PostgreSQL driver. Messages live in one table, one row per (topic, group): `publish` copies a
 * message into every group that exists for its topic, in one statement. Consumers claim rows with
 * `FOR UPDATE SKIP LOCKED` in a short single-statement transaction and never keep a transaction
 * open while a handler runs. A lease is the `visible_at` column: a row is claimable once
 * `visible_at <= now()`, and claiming pushes it `leaseMs` into the future, so an expired lease needs
 * no reaper. `LISTEN/NOTIFY` only wakes consumers early; polling is the safety net.
 *
 * Runtime-agnostic: it talks to whatever pool the caller passes in (`pg.Pool` or a lookalike).
 *
 * @module broker-kit/postgres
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
import { assertDurationOption } from '../options.ts';
import { messageSize } from '../../message.ts';

type Row = Record<string, unknown>;

/** Anything that runs a query: a pool, or a client inside a transaction. `pg.Pool` and `pg.PoolClient` fit. */
export type PgQueryable = {
	/** Runs one statement with `$1`-style parameters. */
	query(text: string, values?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
};

/** A dedicated connection from the pool, used for `LISTEN` and for multi-statement work. */
export type PgClient = PgQueryable & {
	/** `true` destroys the connection instead of returning it to the pool. */
	release(destroy?: boolean): void;
	/** Used for the events `notification` (argument `{ payload?: string }`), `error` and `end`. */
	on(event: string, listener: (...args: never[]) => void): unknown;
};

/** A `pg.Pool` or a lookalike: runs queries and lends a dedicated client. */
export type PgPool = PgQueryable & {
	/** Borrows a client; the driver releases it. */
	connect(): Promise<PgClient>;
};

/** Options of `postgres(...)`. */
export type PostgresOptions = {
	/** A `pg.Pool` (or anything of the same shape). The driver never ends it. */
	pool: PgPool;
	/**
	 * Schema that holds the driver's tables: letters, digits and `_`, not starting with a digit, at
	 * most 63 characters. Default `broker_kit`.
	 */
	schema?: string;
	/** Safety-net poll interval of idle consumers, ms. Default 1000. */
	pollIntervalMs?: number;
	/** How long a `dedupKey` is remembered, ms. Default 24 hours. */
	dedupWindowMs?: number;
	/**
	 * Wake consumers with `LISTEN/NOTIFY`. Set to false behind PgBouncer in transaction mode: then
	 * the driver neither listens nor notifies, and consumers poll. Default true.
	 */
	notify?: boolean;
	/**
	 * Called with errors the LISTEN connection and the driver's background queries survive, such as a
	 * dropped connection. Default `console.error`: these never reach the bus `onError`.
	 */
	onError?: (error: unknown) => void;
};

const DAY_MS = 24 * 60 * 60 * 1000;
const MAX_MESSAGE_BYTES = 64 * 1024 * 1024;
/** One INSERT statement carries at most this many body bytes; bigger batches are split. */
const CHUNK_BYTES = 32 * 1024 * 1024;
/** Deliveries claimed per query. Their leases start at the claim, so keep it small. */
const CLAIM_BATCH = 10;
const SWEEP_EVERY_MS = 60_000;
/** Expired dedup keys deleted per statement; a full batch is followed by another one. */
const SWEEP_BATCH = 1000;
/** SQLSTATEs of a missing table, function or schema: what a database restored empty answers. */
const UNDEFINED_TABLE = '42P01';
const UNDEFINED_FUNCTION = '42883';
const UNDEFINED_SCHEMA = '3F000';
/** Longest wait between attempts while the database keeps failing: a poll, a LISTEN reconnect. */
const MAX_RETRY_WAIT_MS = 5000;
/** Room a message leaves for the dead-letter headers, as the core keeps it (core/bus.ts). */
const DEAD_LETTER_HEADROOM = 2048;

// No `$`, legal in PostgreSQL names: the schema is written inside the `$fn$` quotes of the functions.
const SCHEMA_NAME = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;
// The rules of assertName (driver.ts) and the core's job group, repeated for the SQL functions.
const TOPIC_NAME = '^[a-z0-9][a-z0-9._-]{0,99}$';
const GROUP_NAME = '^[a-z0-9][a-z0-9_-]{0,99}$';
// The rules of assertHeaders and assertText (message.ts). PostgreSQL text cannot hold \x00. The
// spaces are JavaScript's \s spelled out: PostgreSQL's own \s depends on the database's locale. For
// an E'' string, hence the doubled backslashes: a plain one changes its meaning with
// standard_conforming_strings.
const HEADER_NAME = '^[a-z0-9][a-z0-9._-]*$';
const SPACE = String.raw`[\\u0009-\\u000d\\u0020\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000\\ufeff]`;
const UNSAFE_VALUE = String.raw`[\\u0001-\\u0008\\u000a-\\u001f\\u007f]|^${SPACE}|${SPACE}$`;
const JOB_GROUP = 'default';
const quote = (identifier: string) => `"${identifier}"`;

const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, '0'));
function toHex(bytes: Uint8Array): string {
	const parts: string[] = [];
	for (let i = 0; i < bytes.length; i += 8192) {
		let part = '';
		for (const byte of bytes.subarray(i, i + 8192)) part += HEX[byte];
		parts.push(part);
	}
	return parts.join('');
}

function assertSchema(schema: string): void {
	if (!SCHEMA_NAME.test(schema)) throw new TypeError(`Invalid schema name "${schema}"`);
}

/**
 * The functions `ensure` creates, by name. `_publish` is the driver's own batch insert; `publish`
 * and `enqueue` are the public contract for other languages (docs/drivers/postgres.md, "Publishing
 * from SQL"): their names and parameters only ever grow, with defaults. Changing a signature needs
 * the old one in `DROPPED`: an old overload next to the new one makes every call that leaves out
 * the new parameter fail as ambiguous ("function ... is not unique").
 */
function functions(schema: string) {
	const s = quote(schema);
	// Fan-out by copy and dedup in one statement. A dedup key is claimed by inserting it into
	// `dedup`; a live row (expires_at in the future) makes the conflict update a no-op, so the
	// message is dropped. Inside one batch the first message with a key wins. Returns the
	// `topic/group` of every group that got a row; with p_notify it also notifies each of them,
	// payload `schema:topic/group`, delivered at commit.
	const publishBatch = `
DECLARE
	keys text[];
BEGIN
	WITH m AS (
		SELECT * FROM unnest(p_topics, p_ids, p_headers, p_bodies, p_not_before, p_dedup_keys, p_targets)
			WITH ORDINALITY AS t(topic, id, headers, body, not_before, dedup_key, target, ord)
	), keyed AS (
		SELECT DISTINCT ON (topic, dedup_key) * FROM m WHERE dedup_key IS NOT NULL
		ORDER BY topic, dedup_key, ord
	), claimed AS (
		INSERT INTO ${s}.dedup AS d (topic, dedup_key, expires_at)
		SELECT topic, dedup_key, now() + make_interval(secs => p_dedup_window_ms / 1000) FROM keyed
		ON CONFLICT (topic, dedup_key) DO UPDATE SET expires_at = EXCLUDED.expires_at
			WHERE d.expires_at <= now()
		RETURNING topic, dedup_key
	), accepted AS (
		SELECT * FROM m WHERE dedup_key IS NULL
		UNION ALL
		SELECT k.* FROM keyed k JOIN claimed c USING (topic, dedup_key)
	), ins AS (
		INSERT INTO ${s}.messages (topic, grp, id, headers, body, visible_at)
		SELECT a.topic, g.grp, a.id, a.headers::jsonb, decode(a.body, 'hex'),
			COALESCE(to_timestamp(a.not_before / 1000.0), now())
		FROM accepted a JOIN ${s}.groups g ON g.topic = a.topic AND (a.target IS NULL OR g.grp = a.target)
		ORDER BY a.ord
		RETURNING topic, grp
	)
	SELECT array_agg(DISTINCT topic || '/' || grp) INTO keys FROM ins;
	IF p_notify THEN
		PERFORM pg_notify('${schema}', '${schema}:' || k) FROM unnest(keys) AS k;
	END IF;
	RETURN keys;
END`;

	// Builds the same envelope as the core's envelopeHeaders(), with the same UUIDv7 and ms-precision
	// ce-time. uuidv7() is PostgreSQL 18 only, so the id is a v4 with the time stamped over it.
	const limit = MAX_MESSAGE_BYTES - DEAD_LETTER_HEADROOM;
	const publish = `
DECLARE
	t timestamptz := date_trunc('milliseconds', clock_timestamp());
	ms bigint := floor(extract(epoch FROM t) * 1000);
	body bytea;
	envelope jsonb;
	size bigint;
	bad text;
BEGIN
	IF type IS NULL OR type !~ '${TOPIC_NAME}' OR type LIKE '%.${DEAD_LETTER_GROUP}' THEN
		RAISE EXCEPTION 'broker-kit: invalid type "%": use lowercase letters, digits, ".", "_" and "-", at most 100 characters, not ending in ".${DEAD_LETTER_GROUP}"', type
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF group_name IS NOT NULL AND (group_name !~ '${GROUP_NAME}' OR group_name = '${DEAD_LETTER_GROUP}') THEN
		RAISE EXCEPTION 'broker-kit: invalid group_name "%": use lowercase letters, digits, "_" and "-", at most 100 characters, not "${DEAD_LETTER_GROUP}"', group_name
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF data IS NULL THEN
		RAISE EXCEPTION 'broker-kit: data is SQL NULL; pass ''null''::jsonb for a JSON null'
			USING ERRCODE = 'null_value_not_allowed';
	END IF;
	IF source IS NULL OR source = '' THEN
		RAISE EXCEPTION 'broker-kit: source is required (CloudEvents ce-source)'
			USING ERRCODE = 'null_value_not_allowed';
	END IF;
	IF id = '' OR subject = '' OR dedup_key = '' THEN
		RAISE EXCEPTION 'broker-kit: id, subject and dedup_key must not be empty strings; pass NULL to leave them out'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	SELECT v.name INTO bad FROM (VALUES ('source', source), ('subject', subject), ('id', id), ('dedup_key', dedup_key)) AS v(name, value)
	WHERE v.value ~ E'${UNSAFE_VALUE}' LIMIT 1;
	IF bad IS NOT NULL THEN
		RAISE EXCEPTION 'broker-kit: % must be one line, without control characters and without spaces at its start or end', bad
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF dedup_window IS NULL OR dedup_window <= interval '0' THEN
		RAISE EXCEPTION 'broker-kit: dedup_window must be a positive interval'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	IF headers IS NULL OR jsonb_typeof(headers) <> 'object' THEN
		RAISE EXCEPTION 'broker-kit: headers must be a JSON object of strings'
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	SELECT h.key INTO bad FROM jsonb_each(headers) AS h
	WHERE h.key !~ '${HEADER_NAME}' OR jsonb_typeof(h.value) <> 'string' OR h.value #>> '{}' ~ E'${UNSAFE_VALUE}' LIMIT 1;
	IF bad IS NOT NULL THEN
		RAISE EXCEPTION 'broker-kit: invalid header "%": use a name of lowercase letters, digits, ".", "_" and "-", and a string value on one line without control characters or spaces at its edges', bad
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	SELECT h.key INTO bad FROM jsonb_object_keys(headers) AS h(key)
	WHERE h.key IN ('ce-specversion', 'ce-id', 'ce-source', 'ce-type', 'ce-time', 'ce-subject', 'content-type')
		OR h.key LIKE 'bk-%' LIMIT 1;
	IF bad IS NOT NULL THEN
		RAISE EXCEPTION 'broker-kit: header "%" is set by the function (or reserved for broker-kit); pass it as a parameter', bad
			USING ERRCODE = 'invalid_parameter_value';
	END IF;
	body := convert_to(data::text, 'UTF8');
	id := COALESCE(id, encode(set_bit(set_bit(overlay(uuid_send(gen_random_uuid())
		PLACING substring(int8send(ms) FROM 3) FROM 1 FOR 6), 52, 1), 53, 1), 'hex')::uuid::text);
	envelope := headers || jsonb_strip_nulls(jsonb_build_object(
		'ce-specversion', '1.0',
		'ce-id', id,
		'ce-source', source,
		'ce-type', type,
		'ce-time', to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
		'ce-subject', subject,
		'content-type', 'application/json'));
	-- Counted like the core's messageSize: body plus header names and values.
	SELECT octet_length(body) + COALESCE(sum(octet_length(h.key) + octet_length(h.value)), 0) INTO size
	FROM jsonb_each_text(envelope) AS h;
	IF size > ${limit} THEN
		RAISE EXCEPTION 'broker-kit: the message is % bytes (body and headers), over ${limit}: the limit is ${MAX_MESSAGE_BYTES}, less 2 KiB kept for dead-letter headers', size
			USING ERRCODE = 'program_limit_exceeded';
	END IF;
	PERFORM ${s}._publish(
		ARRAY[type],
		ARRAY[id],
		ARRAY[envelope::text],
		ARRAY[encode(body, 'hex')],
		ARRAY[extract(epoch FROM run_at)::float8 * 1000],
		ARRAY[dedup_key],
		extract(epoch FROM dedup_window)::float8 * 1000,
		ARRAY[group_name],
		notify);
	RETURN id;
END`;

	// bus.enqueue declares the job's default group (and its dead-letter topic) before publishing,
	// so a job sent before any worker started waits for one instead of reaching no group.
	const enqueue = `
BEGIN
	IF type IS NOT NULL AND type ~ '${TOPIC_NAME}' THEN
		INSERT INTO ${s}.groups (topic, grp)
		VALUES (type, '${JOB_GROUP}'), (type || '.${JOB_GROUP}.${DEAD_LETTER_GROUP}', '${DEAD_LETTER_GROUP}')
		ON CONFLICT DO NOTHING;
	END IF;
	RETURN ${s}.publish(type, data, source, subject, id, run_at, dedup_key, NULL, headers, dedup_window, notify);
END`;

	const common = `type text, data jsonb, source text, subject text DEFAULT NULL, id text DEFAULT NULL,
		run_at timestamptz DEFAULT NULL, dedup_key text DEFAULT NULL`;
	const tail = `headers jsonb DEFAULT '{}', dedup_window interval DEFAULT '24 hours',
		notify boolean DEFAULT true`;
	return [
		{
			name: '_publish',
			body: publishBatch,
			head: `_publish(p_topics text[], p_ids text[], p_headers text[], p_bodies text[],
				p_not_before float8[], p_dedup_keys text[], p_dedup_window_ms float8, p_targets text[],
				p_notify boolean DEFAULT true) RETURNS text[]`
		},
		{
			name: 'publish',
			body: publish,
			head: `publish(${common}, group_name text DEFAULT NULL, ${tail}) RETURNS text`
		},
		{ name: 'enqueue', body: enqueue, head: `enqueue(${common}, ${tail}) RETURNS text` }
	].map(({ name, body, head }) => ({
		name,
		body,
		ddl: `CREATE OR REPLACE FUNCTION ${s}.${head} LANGUAGE plpgsql AS $fn$${body}$fn$`
	}));
}

/**
 * Signatures of earlier versions, dropped by every `ensure`. Dropping a missing one changes nothing,
 * and an older process that re-created one (a rollback, a straggler restarting) is undone by the
 * next `ensure` of this version.
 */
const DROPPED = [
	// Builds before the notify parameter, when _publish returned void.
	'_publish(text[], text[], text[], text[], float8[], text[], float8, text[])',
	'publish(text, jsonb, text, text, text, timestamptz, text, text, jsonb, interval)',
	'enqueue(text, jsonb, text, text, text, timestamptz, text, jsonb, interval)'
];

/**
 * All SQL for one schema. The statements that make rows claimable return their `topic/group` keys
 * instead of notifying: the driver notifies after they commit (see `wake` in `postgres`).
 */
function sql(schema: string) {
	const s = quote(schema);
	const keys = (rows: string) =>
		`SELECT array_agg(DISTINCT topic || '/' || grp) AS keys FROM ${rows}`;
	return {
		functions: functions(schema),
		dropOld: DROPPED.map((signature) => `DROP FUNCTION IF EXISTS ${s}.${signature};`).join('\n'),
		existingFunctions: `
			SELECT p.proname AS name, p.prosrc AS body FROM pg_proc p
			JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1`,
		existingTables: `
			SELECT count(*)::int AS n FROM pg_tables
			WHERE schemaname = $1 AND tablename IN ('groups', 'messages', 'dedup')`,
		setup: `
			CREATE SCHEMA IF NOT EXISTS ${s};
			CREATE TABLE IF NOT EXISTS ${s}.groups (
				topic text NOT NULL,
				grp text NOT NULL,
				PRIMARY KEY (topic, grp)
			);
			CREATE TABLE IF NOT EXISTS ${s}.messages (
				seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
				topic text NOT NULL,
				grp text NOT NULL,
				id text NOT NULL,
				headers jsonb NOT NULL,
				body bytea NOT NULL,
				attempt integer NOT NULL DEFAULT 0,
				visible_at timestamptz NOT NULL DEFAULT now(),
				claimed boolean NOT NULL DEFAULT false
			) WITH (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 500);
			CREATE INDEX IF NOT EXISTS messages_ready_idx ON ${s}.messages (topic, grp, visible_at, seq);
			CREATE TABLE IF NOT EXISTS ${s}.dedup (
				topic text NOT NULL,
				dedup_key text NOT NULL,
				expires_at timestamptz NOT NULL,
				PRIMARY KEY (topic, dedup_key)
			);
			CREATE INDEX IF NOT EXISTS dedup_expires_idx ON ${s}.dedup (expires_at);`,
		lock: `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		groups: `
			INSERT INTO ${s}.groups (topic, grp)
			SELECT * FROM unnest($1::text[], $2::text[]) ON CONFLICT DO NOTHING`,
		hasGroup: `SELECT 1 FROM ${s}.groups WHERE topic = $1 AND grp = $2`,
		publish: `SELECT ${s}._publish($1::text[], $2::text[], $3::text[], $4::text[], $5::float8[], $6::text[], $7::float8, $8::text[], $9::boolean) AS keys`,
		// The channel is the schema name, so schemas in one database do not hear each other.
		notify: `SELECT pg_notify($1, $1 || ':' || k) FROM unnest($2::text[]) AS k`,
		listen: `LISTEN ${s}`,
		sweepDedup: `
			WITH gone AS (
				DELETE FROM ${s}.dedup WHERE ctid IN (
					SELECT ctid FROM ${s}.dedup WHERE expires_at < now() LIMIT ${SWEEP_BATCH}
					-- Rows another sweep or a publish holds are left for later: waiting on them could deadlock.
					FOR UPDATE SKIP LOCKED)
				RETURNING 1)
			SELECT count(*)::int AS n FROM gone`,
		claim: `
			WITH c AS (
				SELECT seq FROM ${s}.messages
				WHERE topic = $1 AND grp = $2 AND visible_at <= now()
				ORDER BY visible_at, seq LIMIT $3
				FOR UPDATE SKIP LOCKED
			)
			UPDATE ${s}.messages m
			SET visible_at = now() + make_interval(secs => $4::float8 / 1000),
				attempt = m.attempt + 1, claimed = true
			FROM c WHERE m.seq = c.seq
			RETURNING m.seq, m.id, m.headers, m.body, m.attempt`,
		nextWake: `
			SELECT extract(epoch FROM (min(visible_at) - now()))::float8 * 1000 AS ms
			FROM ${s}.messages WHERE topic = $1 AND grp = $2 AND visible_at > now()`,
		// A settle names the message as well as the row: a promoted replica that missed the last commits,
		// or a database restored from a backup, hands the same `seq` out again to other messages.
		ack: `DELETE FROM ${s}.messages WHERE seq = $1 AND attempt = $2 AND id = $3`,
		retry: `
			WITH u AS (
				UPDATE ${s}.messages
				SET visible_at = now() + make_interval(secs => $4::float8 / 1000), claimed = false
				WHERE seq = $1 AND attempt = $2 AND id = $3 RETURNING topic, grp
			)
			${keys('u')}`,
		release: `
			WITH u AS (
				UPDATE ${s}.messages m SET visible_at = now(), claimed = false
				FROM unnest($1::bigint[], $2::integer[], $3::text[]) AS t(seq, attempt, id)
				WHERE m.seq = t.seq AND m.attempt = t.attempt AND m.id = t.id RETURNING m.topic, m.grp
			)
			${keys('u')}`,
		// Delete and insert in one statement: either both happen or neither. A stale delivery
		// deletes nothing, so it inserts nothing.
		deadLetter: `
			WITH d AS (
				DELETE FROM ${s}.messages WHERE seq = $1 AND attempt = $2 AND id = $3
				RETURNING id, headers, body
			), ins AS (
				INSERT INTO ${s}.messages (topic, grp, id, headers, body)
				SELECT $4, '${DEAD_LETTER_GROUP}', id,
					-- headers another program broke (JSON null, an array) do not take the new ones with them
					(CASE jsonb_typeof(headers) WHEN 'object' THEN headers ELSE '{}' END) || $5::jsonb, body
				FROM d
				RETURNING topic, grp
			)
			${keys('ins')}`,
		extend: `
			UPDATE ${s}.messages SET visible_at = now() + make_interval(secs => $4::float8 / 1000)
			WHERE seq = $1 AND attempt = $2 AND id = $3 AND claimed AND visible_at > now()`,
		stats: `
			SELECT count(*) FILTER (WHERE visible_at <= now())::int AS waiting,
				count(*) FILTER (WHERE visible_at > now() AND claimed)::int AS in_flight,
				count(*) FILTER (WHERE visible_at > now() AND NOT claimed)::int AS delayed
			FROM ${s}.messages WHERE topic = $1 AND grp = $2`
	};
}

function validate(messages: OutboundMessage[]): void {
	for (const message of messages) {
		assertName('topic', message.topic);
		const size = messageSize(message.headers, message.body);
		if (size > MAX_MESSAGE_BYTES) {
			throw new RangeError(
				`Message ${message.id} is ${size} bytes, the limit is ${MAX_MESSAGE_BYTES}`
			);
		}
	}
}

function chunked(messages: OutboundMessage[]): OutboundMessage[][] {
	const chunks: OutboundMessage[][] = [];
	let current: OutboundMessage[] = [];
	let bytes = 0;
	for (const message of messages) {
		if (current.length && bytes + message.body.byteLength > CHUNK_BYTES) {
			chunks.push(current);
			[current, bytes] = [[], 0];
		}
		current.push(message);
		bytes += message.body.byteLength;
	}
	if (current.length) chunks.push(current);
	return chunks;
}

/** Inserts one chunk; returns the `topic/group` of every group that got a row. */
async function insertChunk(
	db: PgQueryable,
	statements: ReturnType<typeof sql>,
	messages: OutboundMessage[],
	dedupWindowMs: number,
	notify: boolean
): Promise<string[]> {
	const { rows } = await db.query(statements.publish, [
		messages.map((m) => m.topic),
		messages.map((m) => m.id),
		messages.map((m) => JSON.stringify(m.headers)),
		messages.map((m) => toHex(m.body)),
		messages.map((m) => m.notBefore ?? null),
		messages.map((m) => m.dedupKey ?? null),
		dedupWindowMs,
		messages.map((m) => m.group ?? null),
		notify
	]);
	return (rows[0]?.keys as string[] | null) ?? [];
}

/** Options of `publishIn`. */
export type PublishInOptions = {
	/** Schema the driver uses. Default `broker_kit`. */
	schema?: string;
	/** Must match the driver's `dedupWindowMs`. Default 24 hours. */
	dedupWindowMs?: number;
	/**
	 * Wake consumers with `NOTIFY` at commit. It makes the commit wait for PostgreSQL's global
	 * notify lock; pass false when the consumers poll (`notify: false` on the driver). Default true.
	 */
	notify?: boolean;
};

/**
 * Publishes through a client you already hold, so the messages become visible together with the
 * rest of your transaction: commit delivers them, rollback discards them (transactional outbox).
 * Topics and groups must have been created with `ensure` already. Consumers are woken at commit.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/drivers/postgres.ts#postgres-publish-in -->
 * ```ts
 * import { publishIn } from 'broker-kit/postgres';
 *
 * // Validates the payload, runs publish middleware and ensures the job's topic and group.
 * const message = await bus.prepare(processOrder, { orderId, total });
 *
 * const client = await pool.connect();
 * try {
 * 	await client.query('BEGIN');
 * 	await client.query('INSERT INTO orders (id, total) VALUES ($1, $2)', [orderId, total]);
 * 	await publishIn(client, [message], { schema: 'broker_kit' });
 * 	await client.query('COMMIT');
 * 	client.release();
 * } catch (error) {
 * 	// Closes the connection, which rolls back: it may be broken, or lead to a server gone read-only.
 * 	client.release(true);
 * 	throw error;
 * }
 * ```
 */
export async function publishIn(
	client: PgQueryable,
	messages: OutboundMessage[],
	options: PublishInOptions = {}
): Promise<void> {
	const { schema = 'broker_kit', dedupWindowMs = DAY_MS, notify = true } = options;
	assertSchema(schema);
	validate(messages);
	const statements = sql(schema);
	for (const chunk of chunked(messages)) {
		await insertChunk(client, statements, chunk, dedupWindowMs, notify);
	}
}

/**
 * Creates the PostgreSQL driver over a `pg` pool you own. Messages live in one table, one row per
 * group; consumers claim rows with `FOR UPDATE SKIP LOCKED`. PostgreSQL 15 or newer.
 *
 * @example
 * <!-- snippet: integration/stands/usage/app/drivers/postgres.ts#postgres-setup -->
 * ```ts
 * import { postgres } from 'broker-kit/postgres';
 * import { Pool } from 'pg';
 *
 * const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 10 });
 * const driver = postgres({ pool });
 * ```
 */
export function postgres(options: PostgresOptions): Driver {
	const {
		pool,
		schema = 'broker_kit',
		pollIntervalMs = 1000,
		dedupWindowMs = DAY_MS,
		notify = true,
		onError: reportError = (error: unknown) => console.error(error)
	} = options;
	// Runs from background promises: a handler that throws must not become an unhandled rejection.
	const onError = (error: unknown) => {
		try {
			reportError(error);
		} catch (thrown) {
			console.error(thrown);
		}
	};
	/** Wait before the next attempt after `failures` failures in a row: doubles, up to a ceiling. */
	const retryWait = (baseMs: number, failures: number) =>
		Math.min(baseMs * 2 ** (failures - 1), Math.max(baseMs, MAX_RETRY_WAIT_MS));
	/** Sleeps `ms`, or less when `stop` settles first; leaves no timer behind. */
	const sleep = (ms: number, stop: Promise<unknown>) => {
		let timer: ReturnType<typeof setTimeout> | undefined;
		return Promise.race([
			new Promise((resolve) => (timer = setTimeout(resolve, ms))),
			stop
		]).finally(() => clearTimeout(timer));
	};
	assertSchema(schema);
	assertDurationOption('pollIntervalMs', pollIntervalMs);
	assertDurationOption('dedupWindowMs', dedupWindowMs);
	// pg's Pool exposes its size; LISTEN holds one connection for good, so one is not enough.
	const max = (pool as { options?: { max?: unknown } }).options?.max;
	if (notify && typeof max === 'number' && max < 2) {
		throw new RangeError(
			`The pool has max ${max}: with notify on, the LISTEN connection takes it for good and nothing else gets one. Use max 2 or more, or notify: false`
		);
	}
	const statements = sql(schema);
	const capabilities: Capabilities = {
		maxDelayMs: Infinity,
		lease: { kind: 'timer', maxMs: DAY_MS, extend: true },
		dedup: { windowMs: dedupWindowMs },
		confirm: 'durable',
		maxMessageBytes: MAX_MESSAGE_BYTES
	};

	let closed = false;
	let schemaReady: Promise<void> | undefined;
	let lastSweep = 0;
	/** Background work (settles, releases, sweeps) that `close` waits for. */
	const pending = new Set<Promise<unknown>>();
	/** Wake functions of running consumers, by `topic/group`. */
	const wakers = new Map<string, Set<() => void>>();
	const allWakers = new Set<() => void>();

	const assertOpen = () => {
		if (closed) throw new Error('postgres driver is closed');
	};
	/**
	 * The driver's tables or functions are gone (the database was restored empty, the schema
	 * dropped): the next `ensure` has to create them again instead of trusting `schemaReady`.
	 */
	const forgetIfGone = (error: unknown) => {
		const code = (error as { code?: unknown } | null)?.code;
		const gone =
			code === UNDEFINED_TABLE || code === UNDEFINED_FUNCTION || code === UNDEFINED_SCHEMA;
		if (gone) schemaReady = undefined;
		return gone;
	};
	/** Clients that already have the listener of `borrow`: the pool hands the same ones out again. */
	const guarded = new WeakSet<PgClient>();
	/**
	 * A client for a transaction. `pg` rejects the running query when the connection breaks and also
	 * emits `error` on the client, which ends the process when nobody listens; the pool only listens
	 * while the client is idle.
	 */
	const borrow = async () => {
		const client = await pool.connect();
		if (!guarded.has(client)) {
			guarded.add(client);
			client.on('error', () => {});
		}
		return client;
	};
	const track = <T>(promise: Promise<T>): Promise<T> => {
		pending.add(promise);
		return promise.finally(() => pending.delete(promise));
	};
	/**
	 * Deletes expired dedup keys, at most once a minute per driver. Senders and consumers both call
	 * it: messages sent with `publishIn` or the SQL functions leave keys a driver never publishes.
	 */
	const sweepDedup = () => {
		// Not before this driver has seen the schema: there may be no table to sweep yet.
		if (closed || !schemaReady || Date.now() - lastSweep <= SWEEP_EVERY_MS) return;
		lastSweep = Date.now();
		const sweep = async () => {
			// A full batch means more are expired: go on, so keys cannot pile up faster than they go.
			while (!closed) {
				const { rows } = await pool.query(statements.sweepDedup);
				if (Number(rows[0]?.n ?? 0) < SWEEP_BATCH) break;
			}
		};
		void track(sweep().catch(onError));
	};

	// --- NOTIFY ------------------------------------------------------------------------------

	// PostgreSQL commits transactions that notify one at a time: they hold a global lock through the
	// WAL flush. So the driver's own statements never notify; once they have committed,
	// `notifyGroups` sends one NOTIFY per group, with at most one in flight per group. Whatever
	// commits meanwhile is covered by the next one, sent when it returns: no wake-up is lost, and an
	// insert never waits for the lock.
	/** Groups with a NOTIFY in flight; true when another one has to follow it. */
	const notifying = new Map<string, boolean>();
	const notifyGroups = (keys: string[]) => {
		if (!notify || closed) return;
		const now = keys.filter((key) => {
			const busy = notifying.has(key);
			notifying.set(key, busy);
			return !busy;
		});
		if (!now.length) return;
		void track(pool.query(statements.notify, [schema, now]).then(() => undefined, onError)).finally(
			() => {
				const again = now.filter((key) => notifying.get(key));
				for (const key of now) notifying.delete(key);
				notifyGroups(again);
			}
		);
	};
	const notifyRows = ({ rows }: { rows: Row[] }) =>
		notifyGroups((rows[0]?.keys as string[] | null) ?? []);

	// --- LISTEN connection -------------------------------------------------------------------

	let stopListening: () => void = () => {};
	let listenLoop: Promise<void> | undefined;
	let listening: Promise<void> | undefined;

	const onNotification = ({ payload }: { payload?: string }) => {
		const prefix = `${schema}:`;
		if (!payload?.startsWith(prefix)) return;
		for (const wake of wakers.get(payload.slice(prefix.length)) ?? []) wake();
	};

	/** Starts the LISTEN connection once; resolves when it listens or the first attempt failed. */
	const startListening = (): Promise<void> => {
		if (listening) return listening;
		let ready: () => void = () => {};
		listening = new Promise<void>((resolve) => (ready = resolve));
		const stopped = new Promise<void>((resolve) => (stopListening = resolve));
		listenLoop = (async () => {
			let failures = 0;
			while (!closed) {
				let client: PgClient | undefined;
				try {
					client = await pool.connect();
					const lost = new Promise<unknown>((resolve) => {
						client!.on('error', resolve);
						client!.on('end', () => resolve(new Error('The LISTEN connection ended')));
					});
					client.on('notification', onNotification);
					await client.query(statements.listen);
					failures = 0;
					ready();
					// Notifications sent while the connection was down are gone: let every consumer look.
					for (const wake of allWakers) wake();
					const reason = await Promise.race([lost, stopped]);
					if (reason !== undefined && !closed) onError(reason);
				} catch (error) {
					if (!closed) onError(error);
				} finally {
					ready();
					client?.release(true);
				}
				if (!closed) await sleep(retryWait(1000, ++failures), stopped);
			}
			// Closed before it ever listened: the consumers waiting for it go on and see the close.
			ready();
		})();
		return listening;
	};

	// --- schema and topology -----------------------------------------------------------------

	/**
	 * Whether the schema already has this version's tables and functions, and no function of an
	 * earlier version. Reads only the catalog, so a role without CREATE (one that only sends and
	 * consumes) can run `ensure` once an owner has set the schema up.
	 */
	const upToDate = async () => {
		const [{ rows: tables }, { rows }] = await Promise.all([
			pool.query(statements.existingTables, [schema]),
			pool.query(statements.existingFunctions, [schema])
		]);
		if (tables[0]?.n !== 3) return false;
		const names = new Set<unknown>(statements.functions.map((f) => f.name));
		const ours = rows.filter((row) => names.has(row.name));
		return (
			ours.length === statements.functions.length &&
			statements.functions.every(({ name, body }) =>
				ours.some((row) => row.name === name && row.body === body)
			)
		);
	};

	const setupSchema = async () => {
		if (await upToDate()) return;
		const client = await borrow();
		let failed = false;
		try {
			await client.query('BEGIN');
			await client.query(statements.lock, [`broker-kit:${schema}`]);
			await client.query(statements.setup);
			await client.query(statements.dropOld);
			// Replaced only when the body differs, so a restart does not rewrite the catalog and
			// invalidate the cached plans of every session that calls them.
			const { rows } = await client.query(statements.existingFunctions, [schema]);
			for (const { name, body, ddl } of statements.functions) {
				if (!rows.some((row) => row.name === name && row.body === body)) await client.query(ddl);
			}
			await client.query('COMMIT');
		} catch (error) {
			failed = true;
			await client.query('ROLLBACK').catch(() => {});
			throw error;
		} finally {
			client.release(failed);
		}
	};

	// --- consume -----------------------------------------------------------------------------

	type Held = { seq: string; attempt: number; id: string; settled: boolean };

	async function* consume(sub: Subscription, signal: AbortSignal): AsyncGenerator<Delivery> {
		assertOpen();
		assertName('topic', sub.topic);
		assertName('group', sub.group);
		if (sub.leaseMs > capabilities.lease.maxMs) {
			throw new RangeError(`leaseMs ${sub.leaseMs} is above the limit ${capabilities.lease.maxMs}`);
		}
		const { rows: found } = await pool.query(statements.hasGroup, [sub.topic, sub.group]);
		if (!found.length) {
			throw new Error(`Group "${sub.group}" of topic "${sub.topic}" does not exist: call ensure()`);
		}
		if (notify) await startListening();

		const held = new Set<Held>();
		let dirty = false;
		let nudge: (() => void) | undefined;
		// A wake that arrives while a query is running is remembered in `dirty`, so it is not lost.
		const wake = () => {
			dirty = true;
			nudge?.();
		};
		const nap = (ms: number) =>
			new Promise<void>((resolve) => {
				const timer = setTimeout(done, ms);
				function done() {
					clearTimeout(timer);
					nudge = undefined;
					resolve();
				}
				nudge = done;
			});
		const key = `${sub.topic}/${sub.group}`;
		if (!wakers.has(key)) wakers.set(key, new Set());
		wakers.get(key)!.add(wake);
		allWakers.add(wake);

		const releaseHeld = (list: Held[]) =>
			track(
				pool
					.query(statements.release, [
						list.map((h) => h.seq),
						list.map((h) => h.attempt),
						list.map((h) => h.id)
					])
					.then(notifyRows, onError)
			);

		let releasing: Promise<void> | undefined;
		const onAbort = () => {
			const unsettled = [...held].filter((h) => !h.settled);
			for (const h of unsettled) h.settled = true;
			held.clear();
			if (unsettled.length)
				releasing = Promise.all([releasing, releaseHeld(unsettled)]).then(() => {});
			wake();
		};

		const deliver = (row: Row, h: Held): Delivery => {
			const settle = (run: () => Promise<unknown>): Promise<void> => {
				if (h.settled) return Promise.resolve();
				h.settled = true;
				const done = () => {
					held.delete(h);
					wake();
				};
				if (closed) {
					done();
					return Promise.resolve();
				}
				return track(run().then(() => undefined)).finally(done);
			};
			const body = row.body as Uint8Array;
			return {
				id: h.id,
				headers: row.headers as Headers,
				// pg hands out a Buffer, possibly a view into a shared pool: copy into a plain Uint8Array.
				body: new Uint8Array(body),
				attempt: h.attempt,
				ack: () => settle(() => pool.query(statements.ack, [h.seq, h.attempt, h.id])),
				retry: (delayMs) =>
					settle(() =>
						// Notified even when the delay is long: a consumer asleep until its next poll has to
						// set its timer by the new row, and only it knows how long it sleeps.
						pool
							.query(statements.retry, [h.seq, h.attempt, h.id, Math.max(0, delayMs)])
							.then(notifyRows)
					),
				deadLetter: (headers) =>
					settle(() =>
						pool
							.query(statements.deadLetter, [
								h.seq,
								h.attempt,
								h.id,
								sub.deadLetterTopic,
								JSON.stringify(headers)
							])
							.then(notifyRows)
					),
				release: () =>
					settle(() =>
						pool.query(statements.release, [[h.seq], [h.attempt], [h.id]]).then(notifyRows)
					),
				extend: async () => {
					if (h.settled || closed) return;
					await track(pool.query(statements.extend, [h.seq, h.attempt, h.id, sub.leaseMs]));
				}
			};
		};

		signal.addEventListener('abort', onAbort, { once: true });
		let failures = 0;
		try {
			while (!signal.aborted && !closed) {
				dirty = false;
				let waitMs = pollIntervalMs;
				const free = sub.maxInFlight - held.size;
				sweepDedup();
				if (free > 0) {
					try {
						const { rows } = await pool.query(statements.claim, [
							sub.topic,
							sub.group,
							Math.min(free, CLAIM_BATCH),
							sub.leaseMs
						]);
						failures = 0;
						const claimed = rows
							.sort((a, b) => (BigInt(a.seq as string) < BigInt(b.seq as string) ? -1 : 1))
							.map((row) => ({
								row,
								h: {
									seq: String(row.seq),
									attempt: Number(row.attempt),
									id: row.id as string,
									settled: false
								}
							}));
						for (const { h } of claimed) held.add(h);
						if (signal.aborted) onAbort();
						for (const { row, h } of claimed) {
							// Skipped when the abort or a close released it in the meantime.
							if (closed || h.settled) continue;
							yield deliver(row, h);
						}
						if (claimed.length) continue;
						const { rows: next } = await pool.query(statements.nextWake, [sub.topic, sub.group]);
						const ms = next[0]?.ms;
						// 5 ms of slack: the timer must not fire before the database clock gets there.
						if (typeof ms === 'number') waitMs = Math.min(waitMs, Math.max(ms, 0) + 5);
					} catch (error) {
						// Ending the iteration makes the bus reconnect, which runs ensure again.
						if (forgetIfGone(error)) throw error;
						onError(error);
						// A failing database is not polled harder; the LISTEN reconnect wakes everyone.
						waitMs = retryWait(pollIntervalMs, ++failures);
					}
				}
				if (!dirty) await nap(waitMs);
			}
		} finally {
			signal.removeEventListener('abort', onAbort);
			const group = wakers.get(key);
			group?.delete(wake);
			if (group?.size === 0) wakers.delete(key);
			allWakers.delete(wake);
			await releasing;
		}
	}

	return {
		name: 'postgresql',
		capabilities,

		async ensure(topology: Topology) {
			assertOpen();
			const [topics, groups]: [string[], string[]] = [[], []];
			for (const { name, groups: names } of topology.topics) {
				assertName('topic', name);
				for (const group of names) {
					assertName('group', group);
					topics.push(name);
					groups.push(group);
					if (group !== DEAD_LETTER_GROUP) {
						topics.push(deadLetterTopic(name, group));
						groups.push(DEAD_LETTER_GROUP);
					}
				}
			}
			const declare = async () => {
				schemaReady ??= setupSchema().catch((error) => {
					schemaReady = undefined;
					throw error;
				});
				await schemaReady;
				if (topics.length) await pool.query(statements.groups, [topics, groups]);
			};
			// Once more when the schema turns out to have vanished since it was set up.
			await declare().catch((error) => (forgetIfGone(error) ? declare() : Promise.reject(error)));
		},

		async publish(messages) {
			assertOpen();
			if (!messages.length) return;
			validate(messages);
			const chunks = chunked(messages);
			const keys: string[] = [];
			if (chunks.length === 1) {
				keys.push(
					...(await insertChunk(pool, statements, messages, dedupWindowMs, false).catch((error) => {
						// The bus runs ensure again after a failed send; it must not trust schemaReady.
						forgetIfGone(error);
						throw error;
					}))
				);
			} else {
				// A very large batch is split into several statements; keep it atomic.
				const client = await borrow();
				let failed = false;
				try {
					await client.query('BEGIN');
					for (const chunk of chunks) {
						keys.push(...(await insertChunk(client, statements, chunk, dedupWindowMs, false)));
					}
					await client.query('COMMIT');
				} catch (error) {
					failed = true;
					forgetIfGone(error);
					await client.query('ROLLBACK').catch(() => {});
					throw error;
				} finally {
					client.release(failed);
				}
			}
			notifyGroups(keys);
			if (messages.some((m) => m.dedupKey !== undefined)) sweepDedup();
		},

		consume,

		async describe(topic: string, group?: string): Promise<ChannelDescription> {
			assertName('topic', topic);
			if (group !== undefined) assertName('group', group);
			// The address is the `type` argument of `<schema>.enqueue` (jobs) and `<schema>.publish`
			// (events). Groups are rows, not addresses: other languages only send (see the driver page).
			return { protocol: 'postgres', address: topic, channel: { 'x-postgres-schema': schema } };
		},

		async stats(topic: string, group: string): Promise<QueueStats> {
			const { rows } = await pool.query(statements.stats, [topic, group]);
			const row = rows[0] ?? {};
			return {
				waiting: Number(row.waiting ?? 0),
				inFlight: Number(row.in_flight ?? 0),
				delayed: Number(row.delayed ?? 0)
			};
		},

		async close() {
			closed = true;
			for (const wake of [...allWakers]) wake();
			stopListening();
			await listenLoop;
			await Promise.allSettled([...pending]);
		}
	};
}
