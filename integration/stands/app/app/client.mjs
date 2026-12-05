// The shop's customers and its admin, over HTTP (no broker-kit here):
//   node client.mjs orders <prefix> <from> <count> <paceMs> <mixed|bounce>
//       places orders <prefix>-<from>.. one after another; appends `id status jobId eventId` per
//       order to $OUT/orders-<prefix>.log, then creates $OUT/done-<prefix>. `mixed`: every fifth
//       address is a flaky one; `bounce`: every address bounces.
//   node client.mjs <GET|POST> <path> [json]
//       one request; prints `{ status, body }`.
import { appendFileSync, writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';

const { API = 'http://api:3000', OUT = '/out' } = process.env;
const [command, ...args] = process.argv.slice(2);

async function call(method, path, body) {
	const response = await fetch(`${API}${path}`, {
		method,
		...(body !== undefined && {
			headers: { 'content-type': 'application/json' },
			body: JSON.stringify(body)
		})
	});
	return { status: response.status, body: await response.json().catch(() => null) };
}

if (command === 'orders') {
	const [prefix, from, count, paceMs, kind] = args;
	for (let n = Number(from); n < Number(from) + Number(count); n++) {
		const id = `${prefix}-${n}`;
		const email =
			kind === 'bounce'
				? `customer${n}@bounce.test`
				: n % 5 === 1
					? `flaky.customer${n}@shop.test`
					: `customer${n}@shop.test`;
		let line;
		try {
			const { status, body } = await call('POST', '/orders', { id, email, total: 10 + n / 4 });
			line = `${id} ${status} ${body?.jobId ?? '-'} ${body?.eventId ?? '-'}`;
		} catch (error) {
			line = `${id} error - - ${error.message}`;
		}
		appendFileSync(`${OUT}/orders-${prefix}.log`, `${line}\n`);
		await sleep(Number(paceMs));
	}
	writeFileSync(`${OUT}/done-${prefix}`, '');
} else {
	const [path, json] = args;
	console.log(JSON.stringify(await call(command, path, json && JSON.parse(json))));
}
