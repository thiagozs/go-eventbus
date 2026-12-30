package memory_test

import (
	"testing"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/transporttest"
	"github.com/thiagozs/go-eventbus/memory"
)

func TestConformance(t *testing.T) {
	transporttest.Run(t, func(_ *testing.T, p eventbus.DeliveryPolicy) eventbus.Transport {
		return memory.New(memory.Config{
			MaxDeliveries: p.MaxDeliveries, RedeliveryDelay: p.RedeliveryDelay,
			AckTimeout: p.AckTimeout, OnDeadLetter: p.OnDeadLetter,
		})
	})
}
