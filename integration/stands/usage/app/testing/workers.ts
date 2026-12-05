// #region testing-workers
import type { HandlerContext, PayloadOutput } from 'broker-kit';

import type { sendEmail } from './contracts.ts';

// The handler under test. In an application it would send the email; here it records who got
// one in a list the test passes in, so the test can check it.
export async function handleSendEmail(
	payload: PayloadOutput<typeof sendEmail>,
	_ctx: HandlerContext,
	sent: string[]
) {
	sent.push(payload.to);
}
// #endregion
