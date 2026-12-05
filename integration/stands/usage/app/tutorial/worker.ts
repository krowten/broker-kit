// #region tutorial-worker
import { bus, shutdown } from './bus.ts';
import { orderPlaced, sendConfirmation } from './contracts.ts';
import { createInvoice, emailConfirmation } from './handlers.ts';

const emails = bus.work(sendConfirmation, emailConfirmation, { concurrency: 10 });
const billing = bus.subscribe(orderPlaced, 'billing', createInvoice, { concurrency: 5 });

await Promise.all([emails.ready, billing.ready]);
console.log('worker ready');

process.once('SIGTERM', () => void shutdown());
// #endregion
