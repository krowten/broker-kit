// One job through the in-memory driver, end to end, from the installed package.

import { createBus, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';

// A Standard Schema written out by hand, so the minimal install needs no validation library.
const schema = { '~standard': { version: 1, vendor: 'stand', validate: (value) => ({ value }) } };

export async function roundtrip() {
	const bus = createBus({ driver: memory(), source: 'install-stand' });
	const job = defineJob({ name: 'stand.ping', schema });
	const { promise, resolve, reject } = Promise.withResolvers();
	const timer = setTimeout(() => reject(new Error('the job was not handled within 5 s')), 5000);
	const worker = bus.work(job, (payload) => resolve(payload));
	try {
		await worker.ready;
		await bus.enqueue(job, { n: 1 });
		const payload = await promise;
		if (payload?.n !== 1) throw new Error(`handled ${JSON.stringify(payload)}, expected { n: 1 }`);
	} finally {
		clearTimeout(timer);
		await worker.close();
		await bus.close();
	}
}
