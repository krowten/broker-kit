// #region testing-contracts
import { defineJob } from 'broker-kit';
import { z } from 'zod';

export const sendEmail = defineJob({
	name: 'email.send',
	schema: z.object({ to: z.email(), template: z.string() })
});
// #endregion
