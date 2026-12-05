// The OpenTelemetry Node SDK as an application loads it: `node --import ./telemetry.mjs shop.mjs`.
// http and pg are instrumented; broker-kit instruments itself through @opentelemetry/api. Exporters,
// endpoint, service name and intervals come from the standard OTEL_* variables (run.ts sets them).
// #region otel-node-sdk
// The ESM loader hook goes in first, so the instrumentations see the modules the app imports.
import { register } from 'node:module';

register('@opentelemetry/instrumentation/hook.mjs', import.meta.url);

const { NodeSDK } = await import('@opentelemetry/sdk-node');
const { HttpInstrumentation } = await import('@opentelemetry/instrumentation-http');
const { PgInstrumentation } = await import('@opentelemetry/instrumentation-pg');

const sdk = new NodeSDK({ instrumentations: [new HttpInstrumentation(), new PgInstrumentation()] });
sdk.start();

/** Flushes what is buffered; a service calls it last on shutdown. */
export const shutdownTelemetry = () => sdk.shutdown();
// #endregion
