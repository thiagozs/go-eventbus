package redisbus_test

import (
	"context"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/transporttest"
	"github.com/thiagozs/go-eventbus/redisbus"
)

func TestConformance(t *testing.T) {
	url := os.Getenv("EVENTBUS_REDIS")
	if url == "" {
		t.Skip("defina EVENTBUS_REDIS para testar contra um broker")
	}
	transporttest.Run(t, func(t *testing.T, policy eventbus.DeliveryPolicy) eventbus.Transport {
		tr, err := redisbus.New(context.Background(), redisbus.Config{Addr: url, Delivery: policy})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	})
}

// Um consumidor que morre sem dar ack não pode reter o evento
func TestReclaimsFromDeadConsumer(t *testing.T) {
	addr := os.Getenv("EVENTBUS_REDIS")
	if addr == "" {
		t.Skip("defina EVENTBUS_REDIS para testar contra um broker")
	}
	ctx := context.Background()
	tr, err := redisbus.New(ctx, redisbus.Config{
		Addr: addr, Delivery: eventbus.DeliveryPolicy{AckTimeout: time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	topic := "reclaim-" + uuid.NewV4().String()
	stream := "eventbus:{" + topic + "}"
	if err := client.XGroupCreateMkStream(ctx, stream, "svc", "$").Err(); err != nil {
		t.Fatal(err)
	}
	e, err := eventbus.NewEnvelope("t", eventbus.Event[int]{Type: topic})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Publish(ctx, e); err != nil {
		t.Fatal(err)
	}
	// lê e abandona
	if err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: "svc", Consumer: "morto", Streams: []string{stream, ">"}, Count: 1,
	}).Err(); err != nil {
		t.Fatal(err)
	}

	got := make(chan string, 1)
	if _, err := tr.Subscribe(ctx, topic, "svc", func(_ context.Context, e eventbus.Envelope) error {
		got <- e.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-got:
		if id != e.ID {
			t.Fatalf("id = %s", id)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("evento não foi retomado")
	}
}
