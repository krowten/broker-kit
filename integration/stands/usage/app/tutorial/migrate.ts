// #region tutorial-migrate
import { db } from './bus.ts';
import { migrate } from './schema.ts';

await migrate(db);
await db.end();
// #endregion
