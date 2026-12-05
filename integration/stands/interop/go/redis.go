package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// #region go-redis-group
// A consumer group of its own on the topic's stream, reading from new entries on, like broker-kit's
// groups.
func createGroup(ctx context.Context, rdb *redis.Client, doc Document, topic, group string) (string, string, error) {
	stream, name := doc.Channels[topic].Address, doc.receive(topic, group).RedisGroup.Name
	err := rdb.XGroupCreateMkStream(ctx, stream, name, "$").Err()
	if err != nil && strings.HasPrefix(err.Error(), "BUSYGROUP") {
		err = nil
	}
	return stream, name, err
}

// #endregion

// #region go-redis-entry
// There is no CloudEvents binding for Redis. A broker-kit entry has three fields: id (the message
// id), headers (a JSON object: the CloudEvents attributes as ce-*, content-type, traceparent) and
// body.
func readEntry(entry redis.XMessage) (map[string]string, []byte, error) {
	headers := map[string]string{}
	h, _ := entry.Values["headers"].(string)
	err := json.Unmarshal([]byte(h), &headers)
	body, _ := entry.Values["body"].(string)
	return headers, []byte(body), err
}

func entry(headers map[string]string, body []byte) (map[string]any, error) {
	h, err := json.Marshal(headers)
	return map[string]any{"id": headers["ce-id"], "headers": string(h), "body": body}, err
}

// #endregion

func runRedis(ctx context.Context, doc Document) error {
	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379")})
	stream, name, err := createGroup(ctx, rdb, doc, "order.placed", group)
	if err != nil {
		return err
	}
	replies := doc.Channels["payment.captured"].Address
	fmt.Printf("payments (redis) is waiting for orders on %s\n", stream)
	for {
		// #region go-redis-read
		streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    name,
			Consumer: "payments-1",
			Streams:  []string{stream, ">"},
			Count:    10,
			Block:    5 * time.Second,
		}).Result()
		// #endregion
		if err == redis.Nil {
			continue
		}
		if err != nil {
			return err
		}
		for _, message := range streams[0].Messages {
			headers, body, err := readEntry(message)
			record("received", headers, headers["content-type"], fmt.Sprint(message.Values["id"]), body)
			var order Order
			if err == nil {
				err = json.Unmarshal(body, &order)
			}
			if err != nil || headers["ce-specversion"] != "1.0" || headers["ce-type"] != "order.placed" {
				fmt.Println("not an order.placed CloudEvent:", headers, err)
				continue
			}
			// #region go-redis-reply
			reply, err := paymentCaptured(order, headers["ce-subject"])
			if err != nil {
				return err
			}
			out := map[string]string{
				"ce-specversion": reply.SpecVersion(),
				"ce-id":          reply.ID(),
				"ce-source":      reply.Source(),
				"ce-type":        reply.Type(),
				"ce-time":        reply.Time().UTC().Format(time.RFC3339Nano),
				"ce-subject":     reply.Subject(),
				"content-type":   reply.DataContentType(),
			}
			if traceparent := headers["traceparent"]; traceparent != "" {
				out["traceparent"] = traceparent
			}
			values, err := entry(out, reply.Data())
			if err != nil {
				return err
			}
			if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: replies, Values: values}).Err(); err != nil {
				return err
			}
			// Acknowledge, and delete the entry once every group of the stream has (Redis 8.2+), as
			// broker-kit does: a plain XACK would leave it in the stream for good.
			if err := rdb.Do(ctx, "XACKDEL", stream, name, "ACKED", "IDS", 1, message.ID).Err(); err != nil {
				return err
			}
			// #endregion
			record("sent", out, out["content-type"], reply.ID(), reply.Data())
			fmt.Printf("payment.captured sent for %s (id %s)\n", order.OrderID, reply.ID())
		}
	}
}
