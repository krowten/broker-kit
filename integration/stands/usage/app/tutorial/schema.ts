// #region tutorial-schema
import type { Pool } from 'pg';

export async function migrate(db: Pool) {
	await db.query(`CREATE TABLE IF NOT EXISTS orders (
		id text PRIMARY KEY,
		email text NOT NULL,
		total numeric NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now()
	)`);
	await db.query(`CREATE TABLE IF NOT EXISTS invoices (
		order_id text PRIMARY KEY REFERENCES orders (id),
		amount numeric NOT NULL
	)`);
}
// #endregion
