package main

import (
	"bytes"
	"context"
	"fmt"

	cejs "github.com/cloudevents/sdk-go/protocol/nats_jetstream/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// #region go-nats-consumer
// A durable consumer for the group on the topic's stream, configured like broker-kit's own:
// explicit acks, unlimited redeliveries, only messages published from now on.
func createConsumer(ctx context.Context, js jetstream.JetStream, doc Document, topic, group string) (jetstream.Consumer, error) {
	consumer := doc.receive(topic, group).NATSConsumer
	return js.CreateOrUpdateConsumer(ctx, doc.Channels[topic].NATSStream, jetstream.ConsumerConfig{
		Durable:        consumer.Name,
		FilterSubjects: consumer.FilterSubjects,
		AckPolicy:      jetstream.AckExplicitPolicy,
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		MaxDeliver:     -1,
	})
}

// #endregion

// #region go-nats-read
// The SDK's NATS binding reads broker-kit's headers: `ce-*`, `ce-datacontenttype` included.
func readEvent(ctx context.Context, msg jetstream.Msg) (*cloudevents.Event, error) {
	return binding.ToEvent(ctx, cejs.NewMessage(&nats.Msg{Header: msg.Headers(), Data: msg.Data()}))
}

// #endregion

// #region go-nats-send
// The SDK's NATS binding writes the headers and the body; the message goes out with nats.go's
// JetStream client to the channel address, the topic's subject. The one header added is
// `traceparent`, the primary trace context for broker-kit (it would also take the CloudEvents
// `ce-traceparent` extension, which SDKs write when the distributed tracing extension is set).
func publishPayment(ctx context.Context, js jetstream.JetStream, subject string, event cloudevents.Event, traceparent string) (*nats.Msg, error) {
	var body bytes.Buffer
	header, err := cejs.WriteMsg(ctx, binding.ToMessage(&event), &body)
	if err != nil {
		return nil, err
	}
	if traceparent != "" {
		header.Set("traceparent", traceparent)
	}
	msg := &nats.Msg{Subject: subject, Header: header, Data: body.Bytes()}
	// The message id doubles as the deduplication id: a retried publish is stored once.
	_, err = js.PublishMsg(ctx, msg, jetstream.WithMsgID(event.ID()))
	return msg, err
}

// #endregion

func headersOf(header nats.Header) map[string]string {
	flat := map[string]string{}
	for name := range header {
		flat[name] = header.Get(name)
	}
	return flat
}

func runNats(ctx context.Context, doc Document) error {
	connection, err := nats.Connect(env("NATS_URL", "nats://localhost:4222"))
	if err != nil {
		return err
	}
	js, err := jetstream.New(connection)
	if err != nil {
		return err
	}
	consumer, err := createConsumer(ctx, js, doc, "order.placed", group)
	if err != nil {
		return err
	}
	failed := make(chan error, 1)
	_, err = consumer.Consume(func(msg jetstream.Msg) {
		record("received", headersOf(msg.Headers()), msg.Headers().Get("ce-datacontenttype"), "", msg.Data())
		event, err := readEvent(ctx, msg)
		if err != nil || event.Type() != "order.placed" {
			fmt.Println("not an order.placed CloudEvent:", err)
			msg.Term()
			return
		}
		var order Order
		if err := event.DataAs(&order); err != nil {
			msg.Term()
			return
		}
		reply, err := paymentCaptured(order, event.Subject())
		if err == nil {
			var sent *nats.Msg
			sent, err = publishPayment(ctx, js, doc.Channels["payment.captured"].Address, reply, msg.Headers().Get("traceparent"))
			if err == nil {
				record("sent", headersOf(sent.Header), sent.Header.Get("ce-datacontenttype"), "", sent.Data)
				fmt.Printf("payment.captured sent for %s (id %s)\n", order.OrderID, reply.ID())
				err = msg.Ack()
			}
		}
		if err != nil {
			failed <- err
		}
	})
	if err != nil {
		return err
	}
	fmt.Printf("payments (nats) is waiting for orders on %s\n", doc.Channels["order.placed"].Address)
	return <-failed
}
