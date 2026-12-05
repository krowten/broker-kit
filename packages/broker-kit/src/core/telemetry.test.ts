import type { TextMapPropagator } from '@opentelemetry/api';

import { propagation, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import {
	BasicTracerProvider,
	InMemorySpanExporter,
	SimpleSpanProcessor
} from '@opentelemetry/sdk-trace-base';
import { sleep } from 'bun';
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { z } from 'zod';

import { defineJob } from '../contract.ts';
import { memory } from '../drivers/memory/index.ts';
import { createBus } from './bus.ts';
import { NonRetryableError } from './errors.ts';

// The W3C propagator lives in @opentelemetry/core, which is not a dependency here; this is the
// `traceparent` half of it, enough to link producer and consumer spans.
const traceparent: TextMapPropagator = {
	inject(context, carrier, setter) {
		const span = trace.getSpanContext(context);
		if (!span) return;
		const flags = span.traceFlags.toString(16).padStart(2, '0');
		setter.set(carrier, 'traceparent', `00-${span.traceId}-${span.spanId}-${flags}`);
	},
	extract(context, carrier, getter) {
		const value = getter.get(carrier, 'traceparent');
		const match =
			typeof value === 'string' && /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/.exec(value);
		if (!match) return context;
		return trace.setSpanContext(context, {
			traceId: match[1]!,
			spanId: match[2]!,
			traceFlags: Number.parseInt(match[3]!, 16),
			isRemote: true
		});
	},
	fields: () => ['traceparent']
};

const exporter = new InMemorySpanExporter();

beforeAll(() => {
	trace.setGlobalTracerProvider(
		new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] })
	);
	propagation.setGlobalPropagator(traceparent);
});

afterAll(() => {
	trace.disable();
	propagation.disable();
});

const job = defineJob({ name: 'image.resize', schema: z.object({ url: z.string() }) });

async function spansFor(run: (bus: ReturnType<typeof createBus>) => Promise<void>, count: number) {
	exporter.reset();
	const bus = createBus({ driver: memory() });
	try {
		await run(bus);
		const deadline = Date.now() + 2000;
		while (exporter.getFinishedSpans().length < count && Date.now() < deadline) await sleep(5);
	} finally {
		await bus.close();
	}
	return exporter.getFinishedSpans();
}

test('the consumer span is a child of the producer span', async () => {
	let header: string | undefined;
	const spans = await spansFor(async (bus) => {
		bus.work(job, (_, ctx) => {
			header = ctx.headers.traceparent;
		});
		await bus.enqueue(job, { url: 'https://example.com/a.png' });
	}, 2);
	const send = spans.find((span) => span.name === 'send image.resize')!;
	const process = spans.find((span) => span.name === 'process image.resize')!;
	expect(send.kind).toBe(SpanKind.PRODUCER);
	expect(process.kind).toBe(SpanKind.CONSUMER);
	expect(process.spanContext().traceId).toBe(send.spanContext().traceId);
	expect(process.parentSpanContext?.spanId).toBe(send.spanContext().spanId);
	expect(header).toStartWith(`00-${send.spanContext().traceId}-${send.spanContext().spanId}-`);

	const id = send.attributes['messaging.message.id'];
	expect(send.attributes).toMatchObject({
		'messaging.system': 'memory',
		'messaging.operation.type': 'send',
		'messaging.operation.name': 'send',
		'messaging.destination.name': 'image.resize'
	});
	expect(send.attributes['messaging.message.body.size']).toBeGreaterThan(0);
	expect(process.attributes).toMatchObject({
		'messaging.system': 'memory',
		'messaging.operation.type': 'process',
		'messaging.destination.name': 'image.resize',
		'messaging.consumer.group.name': 'default',
		'messaging.message.id': id as string
	});
	expect(process.status.code).not.toBe(SpanStatusCode.ERROR);
	// The conventions version the names follow, so a backend can translate them when they change.
	for (const span of [send, process]) {
		expect(span.instrumentationScope).toMatchObject({
			name: 'broker-kit',
			schemaUrl: 'https://opentelemetry.io/schemas/1.45.0'
		});
	}
});

test('a failed handler marks the consumer span as an error', async () => {
	const spans = await spansFor(async (bus) => {
		bus.work(job, () => {
			throw new NonRetryableError('corrupt image');
		});
		await bus.enqueue(job, { url: 'x' });
	}, 2);
	const process = spans.find((span) => span.name === 'process image.resize')!;
	expect(process.status).toMatchObject({ code: SpanStatusCode.ERROR, message: 'corrupt image' });
	expect(process.attributes['error.type']).toBe('NonRetryableError');
});

test('prepare records a create span and injects its context', async () => {
	const spans = await spansFor(async (bus) => {
		const message = await bus.prepare(job, { url: 'x' });
		expect(message.headers.traceparent).toBeDefined();
	}, 1);
	expect(spans.map((span) => [span.name, span.attributes['messaging.operation.type']])).toEqual([
		['create image.resize', 'create']
	]);
});

test('a trace carried only in the CloudEvents tracing extension becomes the parent', async () => {
	const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
	exporter.reset();
	const driver = memory();
	const bus = createBus({ driver });
	try {
		bus.work(job, () => {});
		await driver.ensure({ topics: [{ name: 'image.resize', groups: ['default'] }] });
		// What a CloudEvents SDK sends: the trace in `ce-traceparent`, no `traceparent` header.
		await driver.publish([
			{
				id: 'sdk-1',
				topic: 'image.resize',
				headers: {
					'ce-specversion': '1.0',
					'ce-id': 'sdk-1',
					'ce-source': 'go-sdk',
					'ce-type': 'image.resize',
					'content-type': 'application/json',
					'ce-traceparent': `00-${traceId}-00f067aa0ba902b7-01`
				},
				body: new TextEncoder().encode(JSON.stringify({ url: 'x' }))
			}
		]);
		const deadline = Date.now() + 2000;
		while (exporter.getFinishedSpans().length < 1 && Date.now() < deadline) await sleep(5);
	} finally {
		await bus.close();
	}
	const process = exporter.getFinishedSpans().find((span) => span.name === 'process image.resize')!;
	expect(process.spanContext().traceId).toBe(traceId);
	expect(process.parentSpanContext?.spanId).toBe('00f067aa0ba902b7');
});
