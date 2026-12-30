package kafkabus_test

import (
	"context"
	"os"
	"testing"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/transporttest"
	"github.com/thiagozs/go-eventbus/kafkabus"
)

func TestConformance(t *testing.T) {
	url := os.Getenv("EVENTBUS_KAFKA")
	if url == "" {
		t.Skip("defina EVENTBUS_KAFKA para testar contra um broker")
	}
	transporttest.Run(t, func(t *testing.T, policy eventbus.DeliveryPolicy) eventbus.Transport {
		tr, err := kafkabus.New(context.Background(), kafkabus.Config{Brokers: []string{url}, Delivery: policy})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	})
}
