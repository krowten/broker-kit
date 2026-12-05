// The first job of the getting-started guide, on the in-memory driver.
import assert from 'node:assert/strict';

import { ValidationError } from 'broker-kit';

const resized: string[] = [];
const resize = async (url: string, width: number, _options: { signal: AbortSignal }) => {
	resized.push(`${url} ${width}`);
};

// #region getting-started-bus
import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

import { resizeImage } from './contracts.ts';

const bus = createBus({ driver: memory(), source: 'media-service' });

// A worker: starts consuming right away.
bus.work(resizeImage, async ({ url, width }, ctx) => {
	await resize(url, width, { signal: ctx.signal });
});

// Anywhere else in the application:
await bus.enqueue(resizeImage, { url: 'https://example.com/cat.png', width: 640 });

// On shutdown: waits for running handlers, then closes the driver.
await bus.close();
// #endregion

assert.deepEqual(resized, ['https://example.com/cat.png 640']);

// `enqueue` validates before anything is sent.
const other = createBus({ driver: memory() });
await assert.rejects(
	other.enqueue(resizeImage, { url: 'https://example.com/cat.png', width: -1 }),
	ValidationError
);
await other.close();
console.log('getting-started: ok');
