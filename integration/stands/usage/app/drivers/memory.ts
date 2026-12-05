// The memory driver page.
import assert from 'node:assert/strict';

import { defineJob } from 'broker-kit';
import { z } from 'zod';

import { until } from '../wait.ts';
import { exercise } from './exercise.ts';

// #region memory-setup
import { createBus } from 'broker-kit';
import { memory } from 'broker-kit/memory';

const bus = createBus({ driver: memory() });
// #endregion

const job = defineJob({ name: 'usage.memory.simple', schema: z.object({}) });
let handled = 0;
bus.work(job, async () => void handled++);
await bus.enqueue(job, {});
await until(() => handled === 1, 'the job');
await bus.close();
assert.equal(handled, 1);

await exercise(memory(), 'memory');
console.log('memory: ok');
