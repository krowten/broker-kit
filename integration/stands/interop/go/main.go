// The payments service: consumes order.placed and publishes payment.captured over RabbitMQ, NATS
// JetStream or Redis Streams, the broker named by the first argument. Nothing here comes from
// broker-kit: the names come from the AsyncAPI document the broker-kit service generates, the
// message format is the documented one, and the CloudEvents Go SDK encodes and decodes where its
// protocol bindings fit. The `// #region` markers are the fragments the documentation shows; the
// rest is what the interop stand needs to see what went over the wire.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/google/uuid"
)

// #region go-asyncapi
// The parts of the AsyncAPI document that broker-kit's generateAsyncApi({ driver }) writes and
// this service reads: channel addresses with their bindings and extensions, and the groups of the
// receive operations.
type Document struct {
	Channels map[string]struct {
		Address  string `json:"address"`
		Bindings struct {
			AMQP struct {
				Exchange struct {
					Name string `json:"name"`
				} `json:"exchange"`
			} `json:"amqp"`
		} `json:"bindings"`
		NATSStream string `json:"x-nats-stream"`
	} `json:"channels"`
	Operations map[string]Receive `json:"operations"`
}

type Receive struct {
	AMQPQueue struct {
		Name string `json:"name"`
	} `json:"x-amqp-queue"`
	NATSConsumer struct {
		Name           string   `json:"name"`
		FilterSubjects []string `json:"filterSubjects"`
	} `json:"x-nats-consumer"`
	RedisGroup struct {
		Name string `json:"name"`
	} `json:"x-redis-group"`
}

func readDocument(path string) (Document, error) {
	var doc Document
	data, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(data, &doc)
	}
	return doc, err
}

// receive is the operation of one group: its id is "<topic>.<group>.receive".
func (d Document) receive(topic, group string) Receive {
	return d.Operations[topic+"."+group+".receive"]
}

// #endregion

const group = "payments"

// #region go-cloudevent
type Order struct {
	OrderID string `json:"orderId"`
}

type Payment struct {
	OrderID  string `json:"orderId"`
	Amount   int    `json:"amount"`
	Currency string `json:"currency"`
}

// paymentCaptured is the reply to an order, built with the CloudEvents SDK.
func paymentCaptured(order Order, subject string) (cloudevents.Event, error) {
	event := cloudevents.NewEvent()
	event.SetID(uuid.NewString())
	event.SetSource("payments")
	event.SetType("payment.captured")
	event.SetTime(time.Now())
	if subject != "" {
		event.SetSubject(subject)
	}
	err := event.SetData(cloudevents.ApplicationJSON, Payment{order.OrderID, 4200, "EUR"})
	return event, err
}

// #endregion

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

// record writes what the stand checks: every message this service received or sent, as it was on
// the wire.
func record(direction string, headers map[string]string, contentType, messageID string, body []byte) {
	file, err := os.OpenFile(env("OUT", "/out/payments.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		panic(err)
	}
	defer file.Close()
	line, _ := json.Marshal(map[string]any{
		"direction":    direction,
		"headers":      headers,
		"content_type": contentType,
		"message_id":   messageID,
		"body":         string(body),
	})
	file.Write(append(line, '\n'))
}

func main() {
	broker := os.Args[1]
	doc, err := readDocument(env("ASYNCAPI", "/contract/"+broker+".json"))
	if err == nil {
		ctx := context.Background()
		switch broker {
		case "rabbitmq":
			err = runRabbitmq(ctx, doc)
		case "nats":
			err = runNats(ctx, doc)
		case "redis":
			err = runRedis(ctx, doc)
		case "rabbitmq-watermill", "nats-watermill", "redis-watermill":
			err = runWatermill(ctx, strings.TrimSuffix(broker, "-watermill"), doc)
		default:
			err = fmt.Errorf("unknown broker %q", broker)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
