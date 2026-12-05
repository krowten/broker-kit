/**
 * Wire format: CloudEvents 1.0 in binary content mode. Envelope attributes travel as `ce-*`
 * headers, the payload is the UTF-8 JSON body. See docs/reference/message-format.md.
 */
import type { Headers } from './driver.ts';

/** Prefix of every header the library itself adds. */
export const HEADER_PREFIX = 'bk-';

/** Headers the library adds to dead letters and requeued messages. */
export const LIBRARY_HEADERS = {
	deadLetterReason: `${HEADER_PREFIX}dead-letter-reason`,
	deadLetterError: `${HEADER_PREFIX}dead-letter-error`,
	deadLetterAttempts: `${HEADER_PREFIX}dead-letter-attempts`,
	deadLetterGroup: `${HEADER_PREFIX}dead-letter-group`,
	deadLetterAt: `${HEADER_PREFIX}dead-letter-at`,
	requeuedFrom: `${HEADER_PREFIX}requeued-from`
} as const;

const HEADER_NAME = /^[a-z0-9][a-z0-9._-]*$/;
// NATS refuses a line break in a value and trims its edges; other control characters are as risky.
const UNSAFE_VALUE = /[\x00-\x08\x0a-\x1f\x7f]|^\s|\s$/;

/**
 * Throws unless every header reaches consumers unchanged on every driver: a lowercase name of
 * letters, digits, `.`, `_` and `-`, and a string value on one line without spaces at its edges.
 */
export function assertHeaders(headers: Headers): void {
	for (const [name, value] of Object.entries(headers)) {
		if (!HEADER_NAME.test(name)) {
			throw new TypeError(
				`Invalid header name "${name}": use lowercase letters, digits, ".", "_" and "-"`
			);
		}
		if (typeof value !== 'string' || UNSAFE_VALUE.test(value)) {
			throw new TypeError(
				`Invalid value of header "${name}": use a string without line breaks or other control characters, and without spaces at its start or end`
			);
		}
	}
}

/** Throws unless `value` is a non-empty string that every driver carries unchanged in a header. */
export function assertText(name: string, value: unknown): void {
	if (typeof value !== 'string' || value === '' || UNSAFE_VALUE.test(value)) {
		throw new TypeError(
			`${name} must be a non-empty string without line breaks or other control characters, and without spaces at its start or end`
		);
	}
}

/** `text` on one line: control characters become spaces, and the edges are trimmed. */
export const oneLine = (text: string) => text.replace(/[\x00-\x1f\x7f]+/g, ' ').trim();

/**
 * The string-valued entries of `value`, or none when it is not an object: a broker can hold
 * headers that another service wrote as `null`, a number or an array.
 */
export function safeHeaders(value: unknown): Headers {
	if (typeof value !== 'object' || value === null || Array.isArray(value)) return {};
	const headers: Headers = {};
	for (const [name, header] of Object.entries(value)) {
		if (typeof header === 'string') headers[name] = header;
	}
	return headers;
}

/** The CloudEvents envelope of a received message. */
export type Envelope = {
	/** `ce-id`: unique per message. */
	id: string;
	/** `ce-source`: who sent it, the bus `source` option. */
	source: string;
	/** `ce-type`: the job name or event type. */
	type: string;
	/** `ce-time`; optional in CloudEvents. */
	time: Date | undefined;
	/** `ce-subject`: what the message is about, from `SendOptions.subject`. */
	subject: string | undefined;
};

/**
 * A message whose envelope passed the checks; `data` is the parsed JSON body, not yet validated.
 * You meet it as `ConsumeContext.message` in consume middleware, with the validated `payload`
 * in place of `data`.
 */
export type DecodedMessage = Envelope & { headers: Headers; data: unknown };

/**
 * The envelope or body of a received message is not a valid broker-kit / CloudEvents message: a
 * required `ce-*` header is missing or the body is not JSON. The consumer dead-letters it with
 * reason `invalid-message` without calling the handler.
 */
export class InvalidMessageError extends Error {
	override name = 'InvalidMessageError';
}

const hex = (bytes: Uint8Array) =>
	Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');

/** RFC 9562 UUID version 7: 48-bit Unix milliseconds, then random bits. Sorts by creation time. */
export function uuidv7(now = Date.now()): string {
	const b = crypto.getRandomValues(new Uint8Array(16));
	// `& 0xff` keeps the low byte even for values above 2^32 (ToInt32 is modulo 2^32).
	for (let i = 0; i < 6; i++) b[i] = Math.floor(now / 2 ** (8 * (5 - i))) & 0xff;
	b[6] = (b[6]! & 0x0f) | 0x70;
	b[8] = (b[8]! & 0x3f) | 0x80;
	const h = hex(b);
	return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

/** The `ce-*` and `content-type` headers of an outgoing message. */
export function envelopeHeaders(envelope: {
	id: string;
	source: string;
	type: string;
	time: Date;
	subject?: string | undefined;
}): Headers {
	const { id, source, type, time, subject } = envelope;
	return {
		'ce-specversion': '1.0',
		'ce-id': id,
		'ce-source': source,
		'ce-type': type,
		'ce-time': time.toISOString(),
		...(subject !== undefined && { 'ce-subject': subject }),
		'content-type': 'application/json'
	};
}

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

export function encodeBody(payload: unknown): Uint8Array {
	let json: string | undefined;
	try {
		json = JSON.stringify(payload);
	} catch (error) {
		// A BigInt, a cycle, a throwing toJSON: keep JSON.stringify's reason after the documented one.
		throw new TypeError(
			`The payload is not JSON-serializable: ${error instanceof Error ? error.message : error}`,
			{ cause: error }
		);
	}
	if (json === undefined) throw new TypeError('The payload is not JSON-serializable');
	return encoder.encode(json);
}

/** Body plus header names and values, in bytes: what a backend may count against its limit. */
export function messageSize(headers: Headers, body: Uint8Array): number {
	let size = body.byteLength;
	for (const [name, value] of Object.entries(headers)) {
		size += encoder.encode(name).byteLength + encoder.encode(value).byteLength;
	}
	return size;
}

// `application/json`, or any `+json` type such as `application/cloudevents+json`, parameters allowed.
const JSON_CONTENT_TYPE = /^application\/([a-z0-9.+-]*\+)?json\s*(;.*)?$/i;

/** Checks the envelope and parses the body. Throws `InvalidMessageError`. */
export function decode(headers: Headers, body: Uint8Array): DecodedMessage {
	const required = (name: string) => {
		const value = headers[name];
		if (!value) throw new InvalidMessageError(`Missing header ${name}`);
		return value;
	};
	const specversion = required('ce-specversion');
	if (specversion !== '1.0') {
		throw new InvalidMessageError(`Unsupported ce-specversion "${specversion}", expected "1.0"`);
	}
	const contentType = required('content-type');
	if (!JSON_CONTENT_TYPE.test(contentType)) {
		throw new InvalidMessageError(`Unsupported content-type "${contentType}", expected JSON`);
	}
	const rawTime = headers['ce-time'];
	const time = rawTime === undefined ? undefined : new Date(rawTime);
	if (time && Number.isNaN(time.getTime())) {
		throw new InvalidMessageError(`Invalid ce-time "${rawTime}"`);
	}
	let data: unknown;
	try {
		data = JSON.parse(decoder.decode(body));
	} catch (error) {
		throw new InvalidMessageError(
			`The body is not UTF-8 JSON: ${error instanceof Error ? error.message : String(error)}`
		);
	}
	return {
		id: required('ce-id'),
		source: required('ce-source'),
		type: required('ce-type'),
		time,
		subject: headers['ce-subject'],
		headers,
		data
	};
}
