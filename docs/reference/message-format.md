---
description: The exact headers and body of a broker-kit message, so that services in any language can produce and consume them.
---

# Message format

Every broker-kit message is a [CloudEvents 1.0](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md)
event in **binary content mode**: the event attributes travel as message headers, the payload is
the message body. A service in another language can send jobs and events to broker-kit workers, and
read what broker-kit sends, with nothing but these rules.

How headers map onto a particular broker (NATS headers, Redis stream fields, PostgreSQL columns)
is described on each driver's page. This page is about the headers and the body themselves, by the
names the library uses for them. On RabbitMQ the names on the wire follow the official
[CloudEvents AMQP binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/amqp-protocol-binding.md)
instead: `ce-<attribute>` travels as the application property `cloudEvents_<attribute>`,
`content-type` as the AMQP `content-type` property, every other header as an application property
of the same name (see the [RabbitMQ driver](../drivers/rabbitmq.md#message-format)). On NATS they
follow the [CloudEvents NATS binding](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md):
`content-type` travels as `ce-datacontenttype` and the values of `ce-*` headers are percent-encoded
(see the [NATS driver](../drivers/nats.md#headers-and-cloudevents)).

**Structured content mode is not supported.** An event sent as one JSON document with
`content-type: application/cloudevents+json` (`to_structured` in the CloudEvents SDKs) has no
`ce-specversion` header and is dead-lettered as `invalid-message: Missing header ce-specversion`.
Send in binary mode (`to_binary`).

On RabbitMQ the driver also reads, besides the binding's names:

- `cloudEvents:<attribute>`, the binding's other separator;
- `ce-<attribute>` application properties, as the CloudEvents SDKs' RabbitMQ binding (Knative's)
  writes them over AMQP 0-9-1;
- `cloudEvents_time` as an AMQP timestamp, an RFC 3339 string or a number of milliseconds since
  the epoch, which is how clients without the timestamp type send it (the Python `cloudevents`
  2.x AMQP binding through pika, for example).

## Topic

A job is sent to the topic named after the job (`defineJob({ name })`); an event to the topic named
after its type (`defineEvent({ type })`). Topic names use lowercase letters, digits, `.`, `_` and
`-`, at most 100 characters, and do not end in `.dlq`, the suffix of dead-letter topics.

## Headers

Header names are lowercase; values are strings. broker-kit sends only headers that every broker
carries unchanged: names of lowercase letters, digits, `.`, `_` and `-`, and values on one line,
without control characters and without spaces at their start or end (NATS refuses a line break in a
header and trims the edges of a value).

| Header           | Required | Value                                                                                       |
| ---------------- | -------- | ------------------------------------------------------------------------------------------- |
| `ce-specversion` | yes      | `1.0`                                                                                       |
| `ce-id`          | yes      | Unique message id. broker-kit writes a UUIDv7; any unique string works.                     |
| `ce-source`      | yes      | Who sent it, e.g. the service name. broker-kit uses the `source` bus option.                |
| `ce-type`        | yes      | The job name or the event type.                                                             |
| `content-type`   | yes      | `application/json`. Any `+json` type and parameters such as `; charset=utf-8` are accepted. |
| `ce-time`        | no       | When the message was created, RFC 3339 (`2026-11-13T10:00:00.000Z`).                        |
| `ce-subject`     | no       | What the message is about, e.g. an order id.                                                |
| `traceparent`    | no       | W3C Trace Context, to continue a distributed trace.                                         |
| `tracestate`     | no       | W3C Trace Context vendor data.                                                              |

Other headers are passed through untouched and are visible to handlers in `ctx.headers`. Headers
starting with `bk-` are reserved for broker-kit:

| Header                    | Set on                                                             |
| ------------------------- | ------------------------------------------------------------------ |
| `bk-dead-letter-reason`   | Dead letters: `invalid-message`, `non-retryable` or `max-attempts` |
| `bk-dead-letter-error`    | Dead letters: the error message on one line, at most 1 KiB         |
| `bk-dead-letter-attempts` | Dead letters: the attempt that failed                              |
| `bk-dead-letter-group`    | Dead letters: the group the message failed in                      |
| `bk-dead-letter-at`       | Dead letters: when, RFC 3339                                       |
| `bk-requeued-from`        | Requeued messages: the `ce-id` of the dead letter                  |

## Body

The payload as UTF-8 JSON, nothing around it (no CloudEvents `data` wrapper):

```json
{ "to": "ada@example.com", "template": "welcome" }
```

## What a consumer checks

broker-kit accepts a message when `ce-specversion` is `1.0`, `ce-id`, `ce-source` and `ce-type` are
present, `content-type` is JSON, `ce-time` (if present) is a valid date, and the body is valid
UTF-8 JSON. The parsed body is then validated against the contract's schema. A message that fails
any of these is moved to the dead-letter topic with reason `invalid-message` and is not retried.

The topic decides which contract a message is checked against; `ce-type` is not compared with it.

## Sending from Python

This builds a message for RabbitMQ that a broker-kit worker for the job `email.send` accepts, with
the attribute names of the CloudEvents AMQP binding: call
`cloudevent("email.send", {"to": "ada@example.com", "template": "welcome"}, source="billing-service")`,
publish the returned headers and body with `pika` to the exchange `bk.email.send`, and set the
`content_type` property to `application/json`. For NATS, Redis and PostgreSQL the same attributes
are the `ce-*` and `content-type` headers above. The
[Other languages](../guides/other-languages.md) guide shows complete services, for AMQP 0-9-1 and
AMQP 1.0.

<!-- snippet: integration/stands/interop/python/shipping.py#python-cloudevent -->

```py
import json
import uuid
from datetime import datetime, timezone


# The CloudEvents AMQP binding, binary mode: every attribute is an application property named
# cloudEvents_<attribute>, which RabbitMQ shows an AMQP 0-9-1 client as a header of the same name.
# datacontenttype is the content-type property instead.
def cloudevent(event_type: str, payload: dict, source: str, subject: str | None = None):
    headers = {
        "cloudEvents_specversion": "1.0",
        "cloudEvents_id": str(uuid.uuid4()),
        "cloudEvents_source": source,
        "cloudEvents_type": event_type,
        "cloudEvents_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    if subject is not None:
        headers["cloudEvents_subject"] = subject
    return headers, json.dumps(payload).encode("utf-8")
```

## Reading in another language

A message sent by broker-kit carries all the headers above (`ce-time` always, `ce-subject` when
the sender set one, `traceparent` when tracing is active), on RabbitMQ under their binding names. Parse the body as JSON; read
`ce-type` to tell messages apart when one consumer reads several topics.
