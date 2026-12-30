package rabbitbus_test

import (
	"context"
	"os"
	"testing"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/transporttest"
	"github.com/thiagozs/go-eventbus/rabbitbus"
)

func TestConformance(t *testing.T) {
	url := os.Getenv("EVENTBUS_RABBITMQ")
	if url == "" {
		t.Skip("defina EVENTBUS_RABBITMQ para testar contra um broker")
	}
	transporttest.Run(t, func(t *testing.T, policy eventbus.DeliveryPolicy) eventbus.Transport {
		tr, err := rabbitbus.New(context.Background(), rabbitbus.Config{URL: url, Delivery: policy})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	})
}
