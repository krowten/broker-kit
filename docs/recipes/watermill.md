---
description: Share broker-kit topics with Go services on Watermill - RabbitMQ and NATS with the CloudEvents attributes, Redis Streams through the driver's entryFormat.
---

# Watermill

[Watermill](https://watermill.io) is a Go library for message-driven services. A Watermill service
and a broker-kit service can publish and consume the same topics on RabbitMQ, NATS JetStream and
Redis Streams. Checked in both directions with Watermill 1.5.3, watermill-amqp 3.1.0,
watermill-nats 2.2.0 and watermill-redisstream 1.4.5; the table of what works where, and why
Watermill's SQL Pub/Sub cannot share topics with broker-kit's PostgreSQL driver, is in
[Other languages](../guides/other-languages.md#faststream-and-watermill).

The code below is a payments service that reads every exchange, queue, subject, stream and key from
the [AsyncAPI document](../guides/asyncapi.md) the broker-kit side generates and answers each
`order.placed` with a `payment.captured`. The handler is the same on every broker:

<!-- snippet: integration/stands/interop/go/watermill.go#watermill-handler -->

```go
	messages, err := subscriber.Subscribe(ctx, orders)
	if err != nil {
		return err
	}
	fmt.Printf("payments (Watermill, %s) is waiting for orders\n", broker)
	for msg := range messages {
		// A failed reply comes back (Nack) and is tried again; the loop goes on either way.
		if err := handleOrder(broker, msg, publisher, payments); err != nil {
			fmt.Printf("payments: message %s: %v\n", msg.UUID, err)
			msg.Nack()
			continue
		}
		msg.Ack()
	}
	return nil
}

func handleOrder(broker string, msg *message.Message, publisher message.Publisher, payments string) error {
	ce := attributesOf(broker, msg.Metadata)
	if ce["type"] != "order.placed" {
		return nil
	}
	var order Order
	if err := json.Unmarshal(msg.Payload, &order); err != nil {
		// Redelivering it would fail the same way: drop it, with a trace in the log.
		fmt.Printf("payments: dropping message %s, its body is not an order: %v\n", msg.UUID, err)
		return nil
	}
	body, err := json.Marshal(Payment{order.OrderID, 4200, "EUR"})
	if err != nil {
		return err
	}
	reply := message.NewMessage(uuid.NewString(), body)
	attributes := map[string]string{
		"specversion": "1.0",
		"id":          reply.UUID,
		"source":      "payments",
		"type":        "payment.captured",
		"time":        time.Now().UTC().Format(time.RFC3339Nano),
	}
	if subject, ok := ce["subject"]; ok {
		attributes["subject"] = subject
	}
	reply.Metadata = metadataOf(broker, attributes)
	// The order's trace context goes on as traceparent, on every broker.
	if traceparent := msg.Metadata.Get("traceparent"); traceparent != "" {
		reply.Metadata.Set("traceparent", traceparent)
	}
	return publisher.Publish(payments, reply)
}
```

Only the names of the CloudEvents attributes differ, after each broker's binding:

<!-- snippet: integration/stands/interop/go/watermill.go#watermill-attributes -->

```go
// The CloudEvents attributes under each broker's names: cloudEvents_x on RabbitMQ (the AMQP
// binding), ce-x percent-encoded on NATS (the NATS binding), ce-x as is in broker-kit's Redis
// headers. The content type travels as the attribute ce-datacontenttype on NATS, as content-type in
// broker-kit's Redis headers, and as the AMQP property on RabbitMQ (see watermillRabbitmq).
func metadataOf(broker string, attributes map[string]string) message.Metadata {
	metadata := message.Metadata{}
	for name, value := range attributes {
		switch broker {
		case "rabbitmq":
			metadata["cloudEvents_"+name] = value
		case "nats":
			metadata["ce-"+name] = percentEncode(value)
		default:
			metadata["ce-"+name] = value
		}
	}
	if broker == "nats" {
		metadata["ce-datacontenttype"] = "application/json"
	} else if broker == "redis" {
		metadata["content-type"] = "application/json"
	}
	return metadata
}

func attributesOf(broker string, metadata message.Metadata) map[string]string {
	prefix := map[string]string{"rabbitmq": "cloudEvents_"}[broker]
	if prefix == "" {
		prefix = "ce-"
	}
	attributes := map[string]string{}
	for name, value := range metadata {
		if attribute, ok := strings.CutPrefix(name, prefix); ok {
			if broker == "nats" {
				// A value with a broken escape is kept as it came rather than emptied.
				if decoded, err := url.PathUnescape(value); err == nil {
					value = decoded
				}
			}
			attributes[attribute] = value
		}
	}
	return attributes
}

// percentEncode escapes what the NATS binding asks for: space, ", % and everything outside
// printable ASCII.
func percentEncode(value string) string {
	var b strings.Builder
	for _, c := range []byte(value) {
		if c <= ' ' || c >= 0x7f || c == '"' || c == '%' {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}
```

## RabbitMQ

watermill-amqp carries metadata as AMQP headers and the payload as the body. Its topic is the
exchange name; the queue is the group's, declared like broker-kit's own. Two adjustments to the
default marshaler: drop headers that are not strings (Watermill rejects them, and RabbitMQ adds the
number `x-delivery-count` to a redelivered message), and set the content type and message id
properties, which broker-kit reads.

<!-- snippet: integration/stands/interop/go/watermill.go#watermill-rabbitmq -->

```go
// The group's queue, declared like broker-kit's own (a durable quorum queue), bound to the topic's
// fanout exchange; Watermill's topic is the exchange name.
func watermillRabbitmq(doc Document) (message.Subscriber, message.Publisher, error) {
	queue := doc.receive("order.placed", group).AMQPQueue.Name
	config := wmamqp.NewDurablePubSubConfig(env("RABBITMQ_URL", "amqp://localhost:5672/"),
		func(string) string { return queue })
	config.Queue.Arguments = amqp091.Table{"x-queue-type": "quorum", "x-delivery-limit": -1}
	config.Marshaler = wmamqp.DefaultMarshaler{
		// Watermill reads only string headers; RabbitMQ adds x-delivery-count, a number, on redelivery.
		PreprocessDelivery: func(delivery amqp091.Delivery) amqp091.Delivery {
			for name, value := range delivery.Headers {
				if _, ok := value.(string); !ok {
					delete(delivery.Headers, name)
				}
			}
			return delivery
		},
		// broker-kit reads the content type from the property and takes the message id from
		// message-id when there is one.
		PostprocessPublishing: func(publishing amqp091.Publishing) amqp091.Publishing {
			publishing.ContentType = "application/json"
			if id, ok := publishing.Headers["cloudEvents_id"].(string); ok {
				publishing.MessageId = id
			}
			return publishing
		},
	}
	subscriber, err := wmamqp.NewSubscriber(config, watermill.NopLogger{})
	if err != nil {
		return nil, nil, err
	}
	publisher, err := wmamqp.NewPublisher(config, watermill.NopLogger{})
	return subscriber, publisher, err
}
```

## NATS JetStream

watermill-nats (`pkg/jetstream`) carries metadata as NATS headers. Its `ResourceInitializer` returns
a durable consumer of the group on broker-kit's stream, created like broker-kit's own (explicit
acks, new messages only); the publisher sends to the subject it is given.

<!-- snippet: integration/stands/interop/go/watermill.go#watermill-nats -->

```go
// A durable consumer of the group on broker-kit's stream (createConsumer above); Watermill's
// topic only names the subscription, and the publisher sends to the subject it is given.
func watermillNats(ctx context.Context, doc Document) (message.Subscriber, message.Publisher, error) {
	conn, err := nats.Connect(env("NATS_URL", "nats://localhost:4222"))
	if err != nil {
		return nil, nil, err
	}
	subscriber, err := wmjetstream.NewSubscriber(wmjetstream.SubscriberConfig{
		Conn:   conn,
		Logger: watermill.NopLogger{},
		ResourceInitializer: func(ctx context.Context, js jetstream.JetStream, _ string) (jetstream.Consumer, func(context.Context, watermill.LoggerAdapter), error) {
			consumer, err := createConsumer(ctx, js, doc, "order.placed", group)
			return consumer, nil, err
		},
	})
	if err != nil {
		return nil, nil, err
	}
	publisher, err := wmjetstream.NewPublisher(wmjetstream.PublisherConfig{Conn: conn, Logger: watermill.NopLogger{}})
	return subscriber, publisher, err
}
```

## Redis Streams

watermill-redisstream writes the fields `_watermill_message_uuid`, `metadata` (a MessagePack map)
and `payload`, while broker-kit writes `id`, `headers` and `body`. Give the broker-kit driver an
[`entryFormat`](../drivers/redis.md#entry-format) that reads and writes Watermill's layout.

The recipe needs a MessagePack library on the broker-kit side; this one uses
[`@msgpack/msgpack`](https://www.npmjs.com/package/@msgpack/msgpack) (`npm install @msgpack/msgpack`):

<!-- snippet: integration/stands/interop/ts/frameworks/watermill.ts#watermill-entry-format -->

```ts
// watermill.ts
import type { Headers } from 'broker-kit';
import type { RedisEntryFormat } from 'broker-kit/redis';

import { decode as unpack, encode as pack } from '@msgpack/msgpack';

// watermill-redisstream's default marshaller writes three fields: the message UUID, the metadata
// as a MessagePack map of strings (left empty when there is none) and the payload.
const UUID = '_watermill_message_uuid';

export const watermill: RedisEntryFormat = {
	encode: (_topic, { id, headers, body }) => ({
		[UUID]: id,
		metadata: pack(headers),
		payload: body
	}),
	decode(_topic, fields) {
		const uuid = fields.get(UUID);
		if (!uuid) return undefined; // not Watermill's: read it as broker-kit's own
		const metadata = fields.get('metadata');
		const headers = metadata?.byteLength ? (unpack(metadata) as Headers) : {};
		const id = headers['ce-id'] ?? new TextDecoder().decode(uuid);
		return { id, headers, body: fields.get('payload') ?? new Uint8Array() };
	}
};
```

Use it in the driver of every broker-kit service that shares these topics. A key prefix of their
own keeps them apart from topics only broker-kit reads:

<!-- snippet: integration/stands/interop/ts/frameworks.ts#watermill-driver -->

```ts
const watermillDriver = redis({ client, prefix: 'wm', entryFormat: watermill });
```

The Watermill side is a consumer group of its own on the topic's stream:

<!-- snippet: integration/stands/interop/go/watermill.go#watermill-payments -->

```go
// A consumer group of its own on the topic's stream, from new entries on like broker-kit's groups.
func watermillRedis(doc Document) (message.Subscriber, message.Publisher, error) {
	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379")})
	subscriber, err := redisstream.NewSubscriber(redisstream.SubscriberConfig{
		Client:        rdb,
		ConsumerGroup: doc.receive("order.placed", group).RedisGroup.Name,
		Consumer:      "payments-1",
		OldestId:      "$", // the default, "0", reads the whole stream when the group is created
	}, watermill.NopLogger{})
	if err != nil {
		return nil, nil, err
	}
	publisher, err := redisstream.NewPublisher(redisstream.PublisherConfig{Client: rdb}, watermill.NopLogger{})
	return subscriber, publisher, err
}
```

### Things to know

- **The Watermill side sets the CloudEvents metadata** (`ce-specversion`, `ce-id`, `ce-source`,
  `ce-type`, `content-type`); a message without it is dead-lettered by broker-kit as
  `invalid-message`. broker-kit takes the message id from `ce-id`, and from the Watermill UUID when
  `ce-id` is missing.
- **`OldestId: "$"`** makes Watermill's group start at new entries, like broker-kit's groups. Its
  default, `"0"`, reads the whole stream when the group is created.
- **Watermill acknowledges with `XACK`, which keeps the entry in the stream.** broker-kit deletes an
  entry once every group has acknowledged it, but only when a broker-kit group is the last one. On a
  stream Watermill reads, delete what every group has acknowledged from time to time (Redis 8.2+):

  <!-- snippet: integration/stands/interop/ts/frameworks.ts#redis-trim-acked -->

  ```ts
  // Delete the entries every group has acknowledged (Redis 8.2+); unacknowledged ones stay.
  await client.sendCommand(['XTRIM', stream, 'MAXLEN', '0', 'ACKED']);
  ```

  Entries some group has not read or acknowledged yet stay.

- **Delayed messages do not reach Watermill.** broker-kit keeps a delayed message in a sorted set per
  group until it is due, and only broker-kit groups move it into a stream. Do not send with
  `delayMs` or `at` to topics a Watermill service reads.
- **Watermill's own retries** (the `Retry` and `PoisonQueue` middleware) work inside the Go service
  and do not involve broker-kit's retries or dead-letter topics.
