// Package transporttest é a suíte de conformidade de eventbus.Transport
package transporttest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/thiagozs/go-eventbus"
)

// Factory cria um transporte com a política informada
type Factory func(t *testing.T, policy eventbus.DeliveryPolicy) eventbus.Transport

type order struct{ ID string }

const wait = 30 * time.Second

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(wait):
		t.Fatal("nada recebido")
		panic("unreachable")
	}
}

func silent[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("entrega inesperada: %+v", v)
	case <-time.After(500 * time.Millisecond):
	}
}

type fixture struct {
	t         *testing.T
	transport eventbus.Transport
	topic     string
	dead      chan error
}

func setup(t *testing.T, factory Factory) *fixture {
	f := &fixture{t: t, topic: "order.created-" + uuid.NewV4().String(), dead: make(chan error, 10)}
	var once sync.Once
	f.transport = factory(t, eventbus.DeliveryPolicy{
		MaxDeliveries:   3,
		RedeliveryDelay: 100 * time.Millisecond,
		AckTimeout:      10 * time.Second,
		OnDeadLetter:    func(_ string, _ eventbus.Envelope, err error) { f.dead <- err },
	})
	t.Cleanup(func() {
		once.Do(func() {
			if c, ok := f.transport.(interface{ Close() error }); ok {
				c.Close()
			}
		})
	})
	return f
}

func (f *fixture) subscribe(group string, h eventbus.Handler[order]) func() {
	f.t.Helper()
	sub, err := eventbus.SubscribeRemote(context.Background(), f.transport, f.topic, group, h)
	if err != nil {
		f.t.Fatal(err)
	}
	return func() { sub.Close() }
}

func (f *fixture) publish(payload any) eventbus.Envelope {
	f.t.Helper()
	e, err := eventbus.NewEnvelope("orders", eventbus.Event[any]{Type: f.topic, Payload: payload})
	if err != nil {
		f.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	if err := f.transport.Publish(ctx, e); err != nil {
		f.t.Fatal(err)
	}
	return e
}

// Run executa a suíte
func Run(t *testing.T, factory Factory) {
	t.Run("um evento por grupo", func(t *testing.T) {
		f := setup(t, factory)
		billing := make(chan eventbus.Event[order], 10)
		email := make(chan eventbus.Event[order], 10)
		for range 2 {
			f.subscribe("billing", func(_ context.Context, e eventbus.Event[order]) error { billing <- e; return nil })
		}
		f.subscribe("email", func(_ context.Context, e eventbus.Event[order]) error { email <- e; return nil })

		sent := f.publish(order{ID: "o-1"})
		for _, ch := range []chan eventbus.Event[order]{billing, email} {
			got := receive(t, ch)
			if got.ID != sent.ID || got.Payload.ID != "o-1" || got.Source != "orders" || got.Version != 1 {
				t.Fatalf("evento = %+v", got)
			}
		}
		silent(t, billing)
		silent(t, email)
	})

	t.Run("reentrega e dead letter só no grupo que falhou", func(t *testing.T) {
		f := setup(t, factory)
		failing := make(chan string, 20)
		healthy := make(chan string, 20)
		f.subscribe("failing", func(_ context.Context, e eventbus.Event[order]) error {
			failing <- e.ID
			panic("boom")
		})
		f.subscribe("healthy", func(_ context.Context, e eventbus.Event[order]) error {
			healthy <- e.ID
			return nil
		})

		sent := f.publish(order{ID: "o-1"})
		for range 3 {
			if id := receive(t, failing); id != sent.ID {
				t.Fatalf("id = %s", id)
			}
		}
		receive(t, f.dead)
		receive(t, healthy)
		silent(t, failing)
		silent(t, healthy)
	})

	t.Run("payload inválido vai direto para a dead letter", func(t *testing.T) {
		f := setup(t, factory)
		f.subscribe("billing", func(context.Context, eventbus.Event[order]) error {
			t.Error("handler não deveria rodar")
			return nil
		})
		f.publish("não é um objeto")
		if err := receive(t, f.dead); !errors.Is(err, eventbus.ErrPermanent) {
			t.Fatalf("erro = %v", err)
		}
	})

	t.Run("nada se perde com o consumidor parado", func(t *testing.T) {
		f := setup(t, factory)
		started := make(chan struct{})
		var once sync.Once
		stop := f.subscribe("billing", func(ctx context.Context, _ eventbus.Event[order]) error {
			once.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		})
		f.publish(order{ID: "interrompido"})
		receive(t, started)
		stop()
		f.publish(order{ID: "offline"})

		got := make(chan string, 10)
		f.subscribe("billing", func(_ context.Context, e eventbus.Event[order]) error {
			got <- e.Payload.ID
			return nil
		})
		seen := map[string]bool{}
		for len(seen) < 2 {
			seen[receive(t, got)] = true
		}
		if !seen["interrompido"] || !seen["offline"] {
			t.Fatalf("recebidos = %v", seen)
		}
	})
}
