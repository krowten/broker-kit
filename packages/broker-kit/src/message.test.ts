import { describe, expect, test } from 'bun:test';

import { decode, envelopeHeaders, InvalidMessageError, safeHeaders, uuidv7 } from './message.ts';

const encoder = new TextEncoder();

describe('uuidv7', () => {
	test('is a version 7, variant 10 UUID carrying the timestamp', () => {
		const now = Date.UTC(2026, 10, 13, 12, 0, 0, 123);
		const id = uuidv7(now);
		expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
		expect(Number.parseInt(id.replace('-', '').slice(0, 12), 16)).toBe(now);
	});

	test('sorts by creation time and does not repeat', () => {
		const ids = [uuidv7(1_000), uuidv7(2_000), uuidv7(3_000)];
		expect([...ids].sort()).toEqual(ids);
		expect(new Set(Array.from({ length: 1000 }, () => uuidv7())).size).toBe(1000);
	});
});

describe('decode', () => {
	const minimal = {
		'ce-specversion': '1.0',
		'ce-id': 'abc',
		'ce-source': 'billing-service',
		'ce-type': 'invoice.paid',
		'content-type': 'application/json'
	};

	test('accepts the minimal CloudEvents headers another service would send', () => {
		const message = decode(minimal, encoder.encode('{"total":5}'));
		expect(message).toMatchObject({
			id: 'abc',
			source: 'billing-service',
			type: 'invoice.paid',
			time: undefined,
			subject: undefined,
			data: { total: 5 }
		});
	});

	test('round-trips the headers it writes', () => {
		const time = new Date('2026-11-13T10:00:00.000Z');
		const headers = envelopeHeaders({ id: 'x', source: 's', type: 't', time, subject: 'sub' });
		expect(decode(headers, encoder.encode('null'))).toMatchObject({ time, subject: 'sub' });
	});

	test('accepts +json content types and parameters', () => {
		for (const contentType of [
			'application/cloudevents+json',
			'application/json; charset=utf-8',
			'Application/JSON'
		]) {
			expect(decode({ ...minimal, 'content-type': contentType }, encoder.encode('1')).data).toBe(1);
		}
	});

	test('rejects broken envelopes and bodies', () => {
		const { 'ce-id': _, ...withoutId } = minimal;
		const cases: Array<[Record<string, string>, string]> = [
			[withoutId, '{}'],
			[{ ...minimal, 'ce-specversion': '0.3' }, '{}'],
			[{ ...minimal, 'content-type': 'text/plain' }, '{}'],
			[{ ...minimal, 'ce-time': 'yesterday' }, '{}'],
			[minimal, '{not json'],
			[minimal, '']
		];
		for (const [headers, body] of cases) {
			expect(() => decode(headers, encoder.encode(body))).toThrow(InvalidMessageError);
		}
	});
});

test('safeHeaders keeps string values of an object and nothing else', () => {
	expect(safeHeaders(null)).toEqual({});
	expect(safeHeaders('ce-id')).toEqual({});
	expect(safeHeaders(['a'])).toEqual({});
	expect(safeHeaders({ 'ce-id': 'm1', 'ce-time': 5, x: null })).toEqual({ 'ce-id': 'm1' });
});
