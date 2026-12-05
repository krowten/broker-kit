// Recipe: a payload too big for a message travels by reference (the claim check pattern).
import assert from 'node:assert/strict';

import { createBus, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from '../wait.ts';

// Object storage: S3, GCS, a database table. A Map stands in for it here.
const objects = new Map<string, Uint8Array>();
const storage = {
	put: async (key: string, data: Uint8Array) => void objects.set(key, data),
	get: async (key: string) => objects.get(key),
	delete: async (key: string) => void objects.delete(key)
};
const transcoded: number[] = [];
const transcode = async (video: Uint8Array) => void transcoded.push(video.byteLength);

const bus = createBus({ driver: memory(), source: 'recipes' });

// #region large-payloads
const transcodeVideo = defineJob({
	name: 'video.transcode',
	schema: z.object({ key: z.string(), bytes: z.number().int() })
});

// Producer: store the data, send its key.
async function requestTranscode(video: Uint8Array) {
	const key = `uploads/${crypto.randomUUID()}`;
	await storage.put(key, video);
	await bus.enqueue(transcodeVideo, { key, bytes: video.byteLength });
}

// Worker: fetch by key, delete once the work is done.
bus.work(transcodeVideo, async ({ key }) => {
	const video = await storage.get(key);
	// Gone: a run that finished the work and deleted it stopped before the message was acknowledged.
	if (!video) return;
	await transcode(video);
	await storage.delete(key);
});
// #endregion

// 20 MB: above the message limit of RabbitMQ, NATS and Redis; the payload is a few dozen bytes.
await requestTranscode(new Uint8Array(20 * 1024 * 1024));
await until(() => transcoded.length === 1, 'the transcode');
assert.equal(transcoded[0], 20 * 1024 * 1024);
assert.equal(objects.size, 0);
await bus.close();
console.log('recipes/large-payloads: ok');
