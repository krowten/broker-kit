// #region tutorial-mailer
// A stand-in for an email provider's client: it records each email in a table, once per
// idempotency key. Replace it with your provider's SDK.
import { db } from './bus.ts';

export const mailer = {
	async send(
		email: { to: string; subject: string; idempotencyKey: string },
		{ signal }: { signal: AbortSignal }
	) {
		signal.throwIfAborted();
		await db.query(
			`CREATE TABLE IF NOT EXISTS sent_emails (key text PRIMARY KEY, "to" text NOT NULL, subject text NOT NULL)`
		);
		await db.query(
			'INSERT INTO sent_emails (key, "to", subject) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING',
			[email.idempotencyKey, email.to, email.subject]
		);
	}
};
// #endregion
