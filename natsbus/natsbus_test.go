package natsbus_test

import (
	"context"
	"os"
	"testing"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/transporttest"
	"github.com/thiagozs/go-eventbus/natsbus"
)

func TestConformance(t *testing.T) {
	url := os.Getenv("EVENTBUS_NATS")
	if url == "" {
		t.Skip("defina EVENTBUS_NATS para testar contra um broker")
	}
	transporttest.Run(t, func(t *testing.T, policy eventbus.DeliveryPolicy) eventbus.Transport {
		tr, err := natsbus.New(context.Background(), natsbus.Config{URL: url, Delivery: policy})
		if err != nil {
			t.Fatal(err)
		}
		return tr
	})
}
