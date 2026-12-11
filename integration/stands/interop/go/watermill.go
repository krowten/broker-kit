package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wmamqp "github.com/ThreeDotsLabs/watermill-amqp/v3/pkg/amqp"
	wmjetstream "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/jetstream"
	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
)

// runWatermill is the payments service on Watermill, over the broker named by the first argument
// (`<broker>-watermill`). On RabbitMQ and NATS, Watermill carries metadata as headers and the
// payload as the body, so it only sets the CloudEvents attributes under each binding's names; on
// Redis the broker-kit side reads and writes Watermill's own layout through the driver's
// entryFormat (the Watermill recipe). The names come from the AsyncAPI document of the broker-kit
// side, written for drivers with the key prefix `wm`.
func runWatermill(ctx context.Context, broker string, doc Document) error {
	var (
		subscriber message.Subscriber
		publisher  message.Publisher
		orders     string // what Subscribe takes
		payments   string // what Publish takes
		err        error
	)
	switch broker {
	case "rabbitmq":
		subscriber, publisher, err = watermillRabbitmq(doc)
		orders = doc.Channels["order.placed"].Bindings.AMQP.Exchange.Name
		payments = doc.Channels["payment.captured"].Bindings.AMQP.Exchange.Name
	case "nats":
		subscriber, publisher, err = watermillNats(ctx, doc)
		orders, payments = "order.placed", doc.Channels["payment.captured"].Address
	case "redis":
		subscriber, publisher, err = watermillRedis(doc)
		orders, payments = doc.Channels["order.placed"].Address, doc.Channels["payment.captured"].Address
	}
	if err != nil {
		return err
	}
	subscriber = nackFirst{subscriber}
	// #region watermill-handler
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

// #endregion

// nackFirst turns the first delivery of every message down once, so that the stand sees Watermill
// take a redelivered message on every broker (on RabbitMQ one with x-delivery-count).
type nackFirst struct{ message.Subscriber }

func (s nackFirst) Subscribe(ctx context.Context, topic string) (<-chan *message.Message, error) {
	in, err := s.Subscriber.Subscribe(ctx, topic)
	if err != nil {
		return nil, err
	}
	out := make(chan *message.Message)
	go func() {
		defer close(out)
		seen := map[string]bool{}
		for msg := range in {
			if !seen[string(msg.Payload)] {
				seen[string(msg.Payload)] = true
				msg.Nack()
				continue
			}
			out <- msg
		}
	}()
	return out, nil
}

// #region watermill-attributes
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

// #endregion

// #region watermill-rabbitmq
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

// #endregion

// #region watermill-nats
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

// #endregion

// #region watermill-payments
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

// #endregion
