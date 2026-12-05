// The Watermill recipe: broker-kit topics on Redis shared with Go services on Watermill.
// #region watermill-entry-format
// watermill.ts
import type { Headers } from 'broker-kit';
import type { RedisEntryFormat } from 'broker-kit/redis';

import { decode as unpack, encode as pack } from '@msgpack/msgpack';

// watermill-redisstream's default marshaller writes three fields: the message UUID, the metadata
// as a MessagePack map of strings (left empty when there is none) and the payload.
const UUID = '_watermill_message_uuid';

export const watermill: RedisEntryFormat = {
	encode: (_topic, { id, headers, body }) => ({
		[UUID]: id,
		metadata: pack(headers),
		payload: body
	}),
	decode(_topic, fields) {
		const uuid = fields.get(UUID);
		if (!uuid) return undefined; // not Watermill's: read it as broker-kit's own
		const metadata = fields.get('metadata');
		const headers = metadata?.byteLength ? (unpack(metadata) as Headers) : {};
		const id = headers['ce-id'] ?? new TextDecoder().decode(uuid);
		return { id, headers, body: fields.get('payload') ?? new Uint8Array() };
	}
};
// #endregion
