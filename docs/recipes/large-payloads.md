---
description: Send data larger than a broker message - store it in object storage and send its key (the claim check pattern).
---

# Large payloads

Every driver has a message size limit, `maxMessageBytes`, and a send above it throws (see each
driver's Limits section). Payloads are JSON, so files and other binary data would grow by a third
in base64 anyway. Store the data elsewhere and send a reference:

<!-- snippet: integration/stands/usage/app/recipes/large-payloads.ts#large-payloads -->

```ts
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
```

- Delete the object only after the work succeeded: a failed attempt is retried and needs it again.
  A process can still stop between the delete and the acknowledgement, so a missing object on a
  later delivery means the work is done.
- A message that ends in the dead-letter topic still points at its object. Give the bucket a
  lifecycle rule longer than you keep dead letters, or delete the object when you discard the
  dead letter.
- Small binary data can go in the payload as a base64 string, up to the driver's limit.
