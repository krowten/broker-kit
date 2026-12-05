// #region getting-started-contract
import { defineJob } from 'broker-kit';
import { z } from 'zod';

export const resizeImage = defineJob({
	name: 'image.resize',
	schema: z.object({ url: z.url(), width: z.number().int().positive() }),
	description: 'Resize an uploaded image'
});
// #endregion
