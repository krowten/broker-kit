package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Azure/go-amqp"
	ceamqp "github.com/cloudevents/sdk-go/protocol/amqp/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

// #region go-rabbitmq-topology
// AMQP 0-9-1 for the topology and for reading: a durable quorum queue for the group, bound to the
// topic's fanout exchange, the way broker-kit declares its own. x-delivery-limit -1 keeps RabbitMQ
// from dropping a message after 20 failed deliveries.
func declareGroup(channel *amqp091.Channel, doc Document, topic, group string) (string, error) {
	queue := doc.receive(topic, group).AMQPQueue.Name
	exchange := doc.Channels[topic].Bindings.AMQP.Exchange.Name
	_, err := channel.QueueDeclare(queue, true, false, false, false,
		amqp091.Table{"x-queue-type": "quorum", "x-delivery-limit": -1})
	if err == nil {
		err = channel.QueueBind(queue, "", exchange, false, nil)
	}
	return queue, err
}

// #endregion

// #region go-rabbitmq-read
// The SDK's AMQP binding only reads attributes named `cloudEvents:<attribute>`; broker-kit writes
// `cloudEvents_<attribute>`, the separator the binding prefers. So the attributes are read here,
// from the headers an AMQP 0-9-1 client sees.
func readOrder(delivery amqp091.Delivery) (Order, map[string]string, error) {
	attributes := map[string]string{}
	for name, value := range delivery.Headers {
		attributes[name] = fmt.Sprint(value)
	}
	var order Order
	if attributes["cloudEvents_specversion"] != "1.0" || attributes["cloudEvents_type"] != "order.placed" {
		return order, attributes, fmt.Errorf("not an order.placed CloudEvent: %v", attributes)
	}
	return order, attributes, json.Unmarshal(delivery.Body, &order)
}

// #endregion

// #region go-rabbitmq-send
// AMQP 1.0 for sending: the SDK's AMQP binding writes the event into a go-amqp message (attributes
// as `cloudEvents:<attribute>` application properties, which broker-kit reads too), sent to the
// channel address, the AMQP 1.0 address of the topic's exchange. broker-kit reads the trace
// context from a `traceparent` application property, or from the CloudEvents extension when there
// is none; the property is set here because other AMQP tools look for it.
func sendPayment(ctx context.Context, sender *amqp.Sender, event cloudevents.Event, traceparent string) (*amqp.Message, error) {
	message := &amqp.Message{}
	if err := ceamqp.WriteMessage(ctx, binding.ToMessage(&event), message); err != nil {
		return nil, err
	}
	message.Header = &amqp.MessageHeader{Durable: true}
	message.Properties.MessageID = event.ID()
	if traceparent != "" {
		message.ApplicationProperties["traceparent"] = traceparent
	}
	// Send waits for the broker's outcome: accepted means stored.
	return message, sender.Send(ctx, message)
}

// #endregion

func runRabbitmq(ctx context.Context, doc Document) error {
	connection, err := amqp091.Dial(env("RABBITMQ_URL", "amqp://broker_kit:broker_kit@localhost:5672/"))
	if err != nil {
		return err
	}
	channel, err := connection.Channel()
	if err != nil {
		return err
	}
	queue, err := declareGroup(channel, doc, "order.placed", group)
	if err != nil {
		return err
	}
	client, err := amqp.Dial(env("AMQP10_URL", "amqp://localhost:5672"), amqp.ConnSASLPlain("broker_kit", "broker_kit"))
	if err != nil {
		return err
	}
	session, err := client.NewSession()
	if err != nil {
		return err
	}
	sender, err := session.NewSender(amqp.LinkTargetAddress(doc.Channels["payment.captured"].Address))
	if err != nil {
		return err
	}
	deliveries, err := channel.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	fmt.Printf("payments (rabbitmq) is waiting for orders on %s\n", queue)
	for delivery := range deliveries {
		order, attributes, err := readOrder(delivery)
		record("received", attributes, delivery.ContentType, delivery.MessageId, delivery.Body)
		if err != nil {
			fmt.Println(err)
			delivery.Nack(false, false)
			continue
		}
		event, err := paymentCaptured(order, attributes["cloudEvents_subject"])
		if err != nil {
			return err
		}
		message, err := sendPayment(ctx, sender, event, attributes["traceparent"])
		if err != nil {
			return err
		}
		sent := map[string]string{}
		for name, value := range message.ApplicationProperties {
			sent[name] = fmt.Sprint(value)
		}
		record("sent", sent, *message.Properties.ContentType, fmt.Sprint(message.Properties.MessageID), message.GetData())
		fmt.Printf("payment.captured sent for %s (id %s)\n", order.OrderID, event.ID())
		delivery.Ack(false)
	}
	return fmt.Errorf("the RabbitMQ channel closed")
}
