// The Redis driver page's "Entry format" section: a layout for topic streams shared with a program
// that reads CloudEvents in structured mode. Used by redis.ts.
// #region redis-entry-format
import type { Headers } from 'broker-kit';
import type { RedisEntryFormat } from 'broker-kit/redis';

/** CloudEvents in structured mode: the whole event as JSON in the entry's one field `event`. */
export const structured: RedisEntryFormat = {
	encode(_topic, { headers, body }) {
		const event: Record<string, string> = {};
		for (const [name, value] of Object.entries(headers)) {
			if (name.startsWith('ce-')) event[name.slice(3)] = value;
			else if (name === 'content-type') event.datacontenttype = value;
			else event[name] = value; // traceparent: the CloudEvents tracing extension
		}
		event.data_base64 = Buffer.from(body).toString('base64');
		return { event: JSON.stringify(event) };
	},
	decode(_topic, fields) {
		const raw = fields.get('event');
		if (!raw) return undefined; // not this layout: read it as broker-kit's own
		const { data_base64, datacontenttype, ...attributes } = JSON.parse(Buffer.from(raw).toString());
		const headers: Headers = {};
		for (const [name, value] of Object.entries(attributes)) {
			headers[name === 'traceparent' ? name : `ce-${name}`] = String(value);
		}
		if (datacontenttype) headers['content-type'] = datacontenttype;
		return { id: headers['ce-id'] ?? '', headers, body: Buffer.from(data_base64 ?? '', 'base64') };
	}
};
// #endregion
