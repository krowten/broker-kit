# Security

## Reporting a vulnerability

Please report it privately, not as a public issue:

- [Open a private advisory](https://github.com/krowten/broker-kit/security/advisories/new) on this
  repository (preferred: it keeps the report, the fix and the disclosure in one place), or
- email <me@krowten.dev>.

Tell us what you can: the driver and subpath involved, the message or call that triggers it, what an
attacker gets out of it, and a minimal reproduction. You will get an acknowledgement within a week.
If the report turns out to be a real vulnerability, you will be credited in the advisory unless you
ask otherwise.

## What is in scope

broker-kit reads messages that other services, possibly written in other languages, put on a broker.
The parts worth attacking are the ones that handle what arrives there:

- **Validation that can be bypassed.** A payload that reaches a handler although the contract's
  schema should have rejected it.
- **Malformed messages.** A message with crafted headers or body that crashes a worker, stops a
  consumer for good, or makes the library throw outside the documented dead-letter path.
- **Resource exhaustion.** A message or header that makes a worker use unbounded memory or CPU,
  despite the size limits the drivers enforce.
- **Name injection.** A topic or group name that escapes its driver's mapping and reaches another
  application's keys, queues, streams or tables (all names pass `assertName`).
- **SQL injection** in the PostgreSQL driver or its public SQL functions (`enqueue` and `publish`).

## What is not

- Access control on the broker itself. Who may publish to or read from a topic is configured in
  RabbitMQ, NATS, Redis or PostgreSQL; broker-kit uses the connection it is given.
- Message confidentiality. Messages are not encrypted by the library; use TLS to the broker and
  encrypt sensitive payloads yourself.
- Delivery semantics that are documented as at-least-once: a duplicate delivery is expected and
  handlers must be idempotent.
