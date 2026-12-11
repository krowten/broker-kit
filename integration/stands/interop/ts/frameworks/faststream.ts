// The FastStream recipe: broker-kit topics on Redis shared with Python services on FastStream.
// #region faststream-entry-format
// faststream.ts
import type { Headers } from 'broker-kit';
import type { RedisEntryFormat } from 'broker-kit/redis';

// FastStream 0.7 writes a Redis message as one field `__data__`, in its BinaryMessageFormatV1: an
// 8-byte marker, version 1, the offsets of the headers and of the body, the headers as
// length-prefixed strings, then the body. Numbers are big-endian.
const MARKER = Uint8Array.of(0x89, 0x42, 0x49, 0x4e, 0x0d, 0x0a, 0x1a, 0x0a);
const HEADERS_AT = MARKER.length + 2 + 4 + 4;
const utf8 = new TextEncoder();
const text = new TextDecoder();

export const fastStream: RedisEntryFormat = {
	encode(_topic, { headers, body }) {
		const strings = Object.entries(headers)
			.flat()
			.map((s) => utf8.encode(s));
		// Lengths and the header count are 16-bit: a longer one would wrap around and break the frame.
		const tooLong = strings.find((s) => s.byteLength > 0xffff);
		if (tooLong || strings.length / 2 > 0xffff) {
			throw new RangeError('FastStream frames hold header names and values of at most 64 KiB');
		}
		const bodyAt = HEADERS_AT + 2 + strings.reduce((n, s) => n + 2 + s.byteLength, 0);
		const data = new Uint8Array(bodyAt + body.byteLength);
		const view = new DataView(data.buffer);
		data.set(MARKER);
		view.setUint16(MARKER.length, 1);
		view.setUint32(MARKER.length + 2, HEADERS_AT);
		view.setUint32(MARKER.length + 6, bodyAt);
		view.setUint16(HEADERS_AT, strings.length / 2);
		let at = HEADERS_AT + 2;
		for (const s of strings) {
			view.setUint16(at, s.byteLength);
			data.set(s, at + 2);
			at += 2 + s.byteLength;
		}
		data.set(body, bodyAt);
		return { __data__: data };
	},
	decode(_topic, fields) {
		const data = fields.get('__data__');
		if (!data || data.byteLength < HEADERS_AT || MARKER.some((b, i) => data[i] !== b)) {
			return undefined; // not FastStream's: read it as broker-kit's own
		}
		const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
		if (view.getUint16(MARKER.length) !== 1) return undefined;
		const bodyAt = view.getUint32(MARKER.length + 6);
		let at = view.getUint32(MARKER.length + 2);
		// A cut or broken frame is not FastStream's either: broker-kit dead-letters what neither reads.
		const fits = (length: number) => at + length <= bodyAt && bodyAt <= data.byteLength;
		if (!fits(2)) return undefined;
		const count = view.getUint16(at);
		at += 2;
		const readString = () => {
			if (!fits(2) || !fits(2 + view.getUint16(at))) return undefined;
			const length = view.getUint16(at);
			const value = text.decode(data.subarray(at + 2, at + 2 + length));
			at += 2 + length;
			return value;
		};
		const headers: Headers = {};
		for (let i = 0; i < count; i++) {
			const name = readString();
			const value = readString();
			if (name === undefined || value === undefined) return undefined;
			headers[name] = value;
		}
		const body = data.subarray(bodyAt);
		return { id: headers['ce-id'] ?? '', headers, body };
	}
};
// #endregion
