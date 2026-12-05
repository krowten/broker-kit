/**
 * Built-in OpenTelemetry instrumentation. Uses only `@opentelemetry/api`, so it is a no-op until
 * the application registers an SDK. Names follow the OTel messaging semantic conventions.
 */
import type { Attributes, Context, Counter, Histogram, Meter, Span } from '@opentelemetry/api';

import {
	metrics,
	propagation,
	ROOT_CONTEXT,
	SpanKind,
	SpanStatusCode,
	trace
} from '@opentelemetry/api';

const SCOPE = 'broker-kit';
/**
 * The messaging semantic conventions the names below follow. They are still in development upstream,
 * so the schema URL tells a backend which version to translate from when names change.
 */
const SCHEMA = { schemaUrl: 'https://opentelemetry.io/schemas/1.45.0' };

export const ATTR = {
	system: 'messaging.system',
	operationType: 'messaging.operation.type',
	operationName: 'messaging.operation.name',
	destination: 'messaging.destination.name',
	consumerGroup: 'messaging.consumer.group.name',
	messageId: 'messaging.message.id',
	bodySize: 'messaging.message.body.size',
	errorType: 'error.type'
} as const;

const METRIC = {
	sent: 'messaging.client.sent.messages',
	consumed: 'messaging.client.consumed.messages',
	processDuration: 'messaging.process.duration'
} as const;

/** `send` publishes now, `create` builds a message that is sent later (`bus.prepare`). */
export type ProducerOperation = 'send' | 'create';

type Instruments = { meter: Meter; sent: Counter; consumed: Counter; duration: Histogram };
let instruments: Instruments | undefined;

// Looked up on every use: the application may register (or replace) the SDK after import.
function meter(): Instruments {
	const current = metrics.getMeter(SCOPE, undefined, SCHEMA);
	if (instruments?.meter !== current) {
		instruments = {
			meter: current,
			sent: current.createCounter(METRIC.sent, {
				unit: '{message}',
				description: 'Number of messages a producer attempted to send'
			}),
			consumed: current.createCounter(METRIC.consumed, {
				unit: '{message}',
				description: 'Number of messages delivered to the application'
			}),
			duration: current.createHistogram(METRIC.processDuration, {
				unit: 's',
				description: 'Duration of processing one message'
			})
		};
	}
	return instruments;
}

const errorType = (error: unknown) => (error instanceof Error ? error.name : '_OTHER');

function fail(span: Span, attributes: Attributes, error: unknown): void {
	attributes[ATTR.errorType] = errorType(error);
	span.setAttribute(ATTR.errorType, errorType(error));
	if (error instanceof Error) span.recordException(error);
	span.setStatus({
		code: SpanStatusCode.ERROR,
		message: error instanceof Error ? error.message : String(error)
	});
}

/** Starts a producer span; `inject` writes its context into the message headers. */
export function startProducerSpan(
	operation: ProducerOperation,
	attributes: Attributes,
	parent: Context
) {
	const span = trace
		.getTracerProvider()
		.getTracer(SCOPE, undefined, SCHEMA)
		.startSpan(
			`${operation} ${attributes[ATTR.destination]}`,
			{ kind: SpanKind.PRODUCER, attributes },
			parent
		);
	const context = trace.setSpan(parent, span);
	return {
		context,
		inject: (headers: Record<string, string>) => propagation.inject(context, headers),
		/** `sent`: false when a publish middleware skipped the send, which is then not counted. */
		end(error?: unknown, sent = true) {
			const metricAttributes: Attributes = { ...attributes };
			delete metricAttributes[ATTR.messageId];
			delete metricAttributes[ATTR.bodySize];
			if (error !== undefined) fail(span, metricAttributes, error);
			if (operation === 'send' && sent) meter().sent.add(1, metricAttributes);
			span.end();
		}
	};
}

/** Starts a consumer span whose parent is the trace context carried by the message. */
export function startConsumerSpan(attributes: Attributes, headers: Record<string, string>) {
	// A sender that uses a CloudEvents SDK may carry the trace only in the Distributed Tracing
	// extension (`ce-traceparent`); the protocol's own `traceparent` header wins when both are there.
	const carrier =
		headers.traceparent === undefined && headers['ce-traceparent'] !== undefined
			? {
					...headers,
					traceparent: headers['ce-traceparent'],
					...(headers['ce-tracestate'] !== undefined && { tracestate: headers['ce-tracestate'] })
				}
			: headers;
	const parent = propagation.extract(ROOT_CONTEXT, carrier);
	const span = trace
		.getTracerProvider()
		.getTracer(SCOPE, undefined, SCHEMA)
		.startSpan(
			`process ${attributes[ATTR.destination]}`,
			{ kind: SpanKind.CONSUMER, attributes },
			parent
		);
	const started = performance.now();
	return {
		context: trace.setSpan(parent, span),
		end(error?: unknown) {
			const metricAttributes: Attributes = { ...attributes };
			delete metricAttributes[ATTR.messageId];
			delete metricAttributes[ATTR.bodySize];
			if (error !== undefined) fail(span, metricAttributes, error);
			const { consumed, duration } = meter();
			consumed.add(1, metricAttributes);
			duration.record((performance.now() - started) / 1000, metricAttributes);
			span.end();
		}
	};
}
