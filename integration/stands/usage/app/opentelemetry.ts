// The OpenTelemetry guide: a hand-assembled SDK with an in-memory exporter, the spans the guide
// lists, and the middleware example.
import type { Driver, Middleware as MiddlewareType } from 'broker-kit';

import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';

import { context, metrics, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import {
	BasicTracerProvider,
	InMemorySpanExporter,
	SimpleSpanProcessor
} from '@opentelemetry/sdk-trace-base';
import { AggregationTemporality, MeterProvider, MetricReader } from '@opentelemetry/sdk-metrics';
import { createBus, defineJob } from 'broker-kit';
import { memory } from 'broker-kit/memory';
import { z } from 'zod';

import { until } from './wait.ts';

// The SDK the guide says the application registers: a context manager and a tracer provider.
const exporter = new InMemorySpanExporter();
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
trace.setGlobalTracerProvider(
	new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] })
);
// And a meter provider with a reader the program collects from itself.
class CollectingReader extends MetricReader {
	protected override async onForceFlush() {}
	protected override async onShutdown() {}
}
const reader = new CollectingReader({
	aggregationTemporalitySelector: () => AggregationTemporality.CUMULATIVE
});
metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));

// #region opentelemetry-propagator
import { propagation } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';

propagation.setGlobalPropagator(new W3CTraceContextPropagator());
// #endregion

const sendEmail = defineJob({ name: 'email.send', schema: z.object({ to: z.string() }) });
const spans = (name: string) => exporter.getFinishedSpans().filter((span) => span.name === name);

// The middleware example: a tenant header written on publish and restored around the handler.
const tenantStore = new AsyncLocalStorage<string | undefined>();
const currentTenant = () => 'acme';
const runAsTenant = (tenant: string | undefined, next: () => Promise<void>) =>
	tenantStore.run(tenant, next);
const calls: string[] = [];
const logging: MiddlewareType = {
	async publish(ctx, next) {
		calls.push(`publish ${ctx.contract.topic}`);
		await next();
	}
};
const driver: Driver = memory();

// #region opentelemetry-middleware
import type { Middleware } from 'broker-kit';

const tenant: Middleware = {
	async publish(ctx, next) {
		ctx.headers['x-tenant'] = currentTenant();
		await next();
	},
	async consume(ctx, next) {
		await runAsTenant(ctx.message.headers['x-tenant'], next);
	}
};

const bus = createBus({ driver, middleware: [logging, tenant] });
// #endregion

// A request span, an enqueue inside it, a handler that fails once.
const seen: { headers: Record<string, string>; tenant: string | undefined; id: string }[] = [];
bus.work(
	sendEmail,
	async (_payload, ctx) => {
		seen.push({ headers: ctx.headers, tenant: tenantStore.getStore(), id: ctx.id });
		if (ctx.attempt === 1) throw new Error('smtp down');
	},
	{ backoff: () => 5 }
);
const tracer = trace.getTracer('usage-stand');
const request = tracer.startSpan('request');
const sent = await context.with(trace.setSpan(context.active(), request), () =>
	bus.enqueue(sendEmail, { to: 'ada@example.com' })
);
request.end();
await until(() => seen.length === 2 && spans('process email.send').length === 2, 'both deliveries');

const [send] = spans('send email.send');
assert.ok(send);
assert.equal(send.kind, SpanKind.PRODUCER);
assert.equal(send.spanContext().traceId, request.spanContext().traceId);
assert.equal(send.parentSpanContext?.spanId, request.spanContext().spanId);

// The trace context crossed the broker in `traceparent`; the process span is a child of send.
const traceparent = seen[0]?.headers.traceparent;
assert.equal(traceparent, `00-${send.spanContext().traceId}-${send.spanContext().spanId}-01`);
const processed = spans('process email.send');
for (const span of processed) {
	assert.equal(span.kind, SpanKind.CONSUMER);
	assert.equal(span.spanContext().traceId, send.spanContext().traceId);
	assert.equal(span.parentSpanContext?.spanId, send.spanContext().spanId);
	assert.equal(span.attributes['messaging.system'], 'memory');
	assert.equal(span.attributes['messaging.operation.type'], 'process');
	assert.equal(span.attributes['messaging.destination.name'], 'email.send');
	assert.equal(span.attributes['messaging.consumer.group.name'], 'default');
	assert.equal(span.attributes['messaging.message.id'], sent.id);
	assert.equal(span.attributes['messaging.message.body.size'], '{"to":"ada@example.com"}'.length);
}
// A retry is a separate process span with the same message id; the failed one has status ERROR.
const failed = processed.filter((span) => span.status.code === SpanStatusCode.ERROR);
assert.equal(failed.length, 1);
assert.equal(failed[0]?.attributes['error.type'], 'Error');
assert.equal(send.attributes['messaging.operation.type'], 'send');

// Middleware: the tenant header went out and came back, and the first middleware runs first.
assert.equal(seen[0]?.headers['x-tenant'], 'acme');
assert.equal(seen[0]?.tenant, 'acme');
assert.deepEqual(calls, ['publish email.send']);

// `prepare` creates the message under a `create` span.
await bus.prepare(sendEmail, { to: 'grace@example.com' });
assert.equal(spans('create email.send').length, 1);
assert.equal(spans('create email.send')[0]?.kind, SpanKind.PRODUCER);

// A message without trace context starts a new trace.
exporter.reset();
await driver.publish([
	{
		id: 'raw-1',
		topic: 'email.send',
		headers: {
			'ce-specversion': '1.0',
			'ce-id': 'raw-1',
			'ce-source': 'other',
			'ce-type': 'email.send',
			'content-type': 'application/json'
		},
		body: new TextEncoder().encode('{"to":"raw@example.com"}')
	}
]);
await until(() => seen.length === 4, 'the raw message');
await until(() => spans('process email.send').length === 2, 'its spans');
const [fresh] = spans('process email.send');
assert.equal(fresh?.parentSpanContext, undefined);

// The metrics the guide's table lists, with its units and attributes.
const { resourceMetrics } = await reader.collect();
const scope = resourceMetrics.scopeMetrics.find((scope) => scope.scope.name === 'broker-kit');
assert.ok(scope, 'metrics are recorded under the scope broker-kit');
const metric = (name: string) => {
	const found = scope.metrics.find((m) => m.descriptor.name === name);
	assert.ok(found, `metric ${name} is recorded`);
	return found;
};
const sentMetric = metric('messaging.client.sent.messages');
assert.equal(sentMetric.descriptor.unit, '{message}');
assert.ok(
	sentMetric.dataPoints.some(
		(point) => point.attributes['messaging.destination.name'] === 'email.send'
	)
);
const consumedMetric = metric('messaging.client.consumed.messages');
assert.equal(consumedMetric.descriptor.unit, '{message}');
assert.ok(
	consumedMetric.dataPoints.some(
		(point) => point.attributes['messaging.consumer.group.name'] === 'default'
	)
);
const durationMetric = metric('messaging.process.duration');
assert.equal(durationMetric.descriptor.unit, 's');
assert.ok(durationMetric.dataPoints.some((point) => point.attributes['error.type'] !== undefined));
for (const { attributes } of [...sentMetric.dataPoints, ...consumedMetric.dataPoints]) {
	assert.equal(attributes['messaging.message.id'], undefined, 'metrics carry no message id');
}

await bus.close();
console.log('opentelemetry: ok');
