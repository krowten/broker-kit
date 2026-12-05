"""Billing over PostgreSQL: enqueues a job and publishes an event with SQL.

Plain psycopg 3. Nothing here comes from broker-kit: the public SQL functions broker_kit.enqueue and
broker_kit.publish build the messages. The `# region` markers are the fragments the documentation
shows; the rest is what the interop stand needs to check what was sent.
"""

import json
import os
import uuid

import psycopg

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://broker_kit:broker_kit@localhost:5432/broker_kit")
OUT = os.environ.get("OUT", "/out/billing-postgres.jsonl")
ASYNCAPI = os.environ.get("ASYNCAPI", "/contract/postgres.json")

# On PostgreSQL a channel's address is the `type` argument of the functions, and x-postgres-schema
# the schema they live in. The SQL below names both; check that the document agrees.
with open(ASYNCAPI) as f:
    asyncapi = json.load(f)
for topic in ("email.send", "invoice.created"):
    channel = asyncapi["channels"][topic]
    assert (channel["address"], channel["x-postgres-schema"]) == (topic, "broker_kit"), channel

# A trace context of this service's own, to see it arrive on the other side.
traceparent = f"00-{uuid.uuid4().hex}-{uuid.uuid4().hex[:16]}-01"

with psycopg.connect(DATABASE_URL) as setup:
    setup.execute("CREATE TABLE IF NOT EXISTS invoices (id text PRIMARY KEY, total numeric NOT NULL)")

# region postgres-py-send
import psycopg
from psycopg.types.json import Jsonb

# One transaction: the invoice, the job and the event are stored together or not at all.
with psycopg.connect(DATABASE_URL) as conn, conn.transaction():
    conn.execute("INSERT INTO invoices (id, total) VALUES (%s, %s)", ("inv-7", 42.0))
    job_id = conn.execute(
        "SELECT broker_kit.enqueue(%s, %s, %s, subject => %s, headers => %s)",
        (
            "email.send",
            Jsonb({"to": "ada@example.com", "template": "invoice"}),
            "billing",
            "inv-7",
            Jsonb({"traceparent": traceparent}),
        ),
    ).fetchone()[0]
    event_id = conn.execute(
        "SELECT broker_kit.publish(%s, %s, %s, subject => %s, headers => %s)",
        (
            "invoice.created",
            Jsonb({"orderId": "o-1001", "amount": 4200, "currency": "EUR"}),
            "billing",
            "o-1001",
            Jsonb({"traceparent": traceparent}),
        ),
    ).fetchone()[0]
# endregion

with open(OUT, "a") as out:
    for topic, message_id, subject, payload in (
        ("email.send", job_id, "inv-7", {"to": "ada@example.com", "template": "invoice"}),
        ("invoice.created", event_id, "o-1001", {"orderId": "o-1001", "amount": 4200, "currency": "EUR"}),
    ):
        out.write(json.dumps({
            "direction": "sent",
            "topic": topic,
            "id": message_id,
            "subject": subject,
            "traceparent": traceparent,
            "payload": payload,
        }) + "\n")
print(f"billing (PostgreSQL) sent job {job_id} and event {event_id}")
