package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thiagozs/go-eventbus"
)

type order struct{ ID string }

func publish(t *testing.T, tr *Transport, payload any) eventbus.Envelope {
	t.Helper()
	e, err := eventbus.NewEnvelope("orders", eventbus.Event[any]{Type: "order.created", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Publish(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	return e
}

func subscribe(t *testing.T, tr *Transport, group string, h eventbus.Handler[order]) func() {
	t.Helper()
	sub, err := eventbus.SubscribeRemote(context.Background(), tr, "order.created", group, h)
	if err != nil {
		t.Fatal(err)
	}
	return func() { sub.Close() }
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("nada recebido")
		panic("unreachable")
	}
}

func silent[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("entrega inesperada: %+v", v)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestEachGroupReceivesOnce(t *testing.T) {
	tr := New(Config{})
	defer tr.Close()

	billing := make(chan eventbus.Event[order], 2)
	email := make(chan eventbus.Event[order], 2)
	// dois consumidores no mesmo grupo dividem as entregas
	for range 2 {
		subscribe(t, tr, "billing", func(_ context.Context, e eventbus.Event[order]) error { billing <- e; return nil })
	}
	subscribe(t, tr, "email", func(_ context.Context, e eventbus.Event[order]) error { email <- e; return nil })

	sent := publish(t, tr, order{ID: "o-1"})
	for _, ch := range []chan eventbus.Event[order]{billing, email} {
		got := receive(t, ch)
		if got.ID != sent.ID || got.Payload.ID != "o-1" || got.Source != "orders" || got.Version != 1 {
			t.Fatalf("evento = %+v", got)
		}
		silent(t, ch)
	}
}

func TestFailureIsRedeliveredOnlyToFailedGroup(t *testing.T) {
	dead := make(chan error, 1)
	tr := New(Config{
		MaxDeliveries:   3,
		RedeliveryDelay: time.Millisecond,
		OnDeadLetter:    func(_ string, _ eventbus.Envelope, err error) { dead <- err },
	})
	defer tr.Close()

	failing := make(chan string, 10)
	healthy := make(chan string, 10)
	subscribe(t, tr, "failing", func(_ context.Context, e eventbus.Event[order]) error {
		failing <- e.ID
		panic("boom")
	})
	subscribe(t, tr, "healthy", func(_ context.Context, e eventbus.Event[order]) error {
		healthy <- e.ID
		return nil
	})

	sent := publish(t, tr, order{ID: "o-1"})
	for range 3 {
		if id := receive(t, failing); id != sent.ID {
			t.Fatalf("id = %s", id)
		}
	}
	receive(t, dead)
	receive(t, healthy)
	silent(t, failing)
	silent(t, healthy)
}

func TestInvalidPayloadGoesStraightToDeadLetter(t *testing.T) {
	dead := make(chan error, 1)
	tr := New(Config{OnDeadLetter: func(_ string, _ eventbus.Envelope, err error) { dead <- err }})
	defer tr.Close()
	subscribe(t, tr, "billing", func(context.Context, eventbus.Event[order]) error {
		t.Error("handler não deveria rodar")
		return nil
	})

	publish(t, tr, "não é um objeto")
	if err := receive(t, dead); !errors.Is(err, eventbus.ErrPermanent) {
		t.Fatalf("erro = %v", err)
	}
}

func TestPendingSurvivesConsumerClose(t *testing.T) {
	tr := New(Config{MaxDeliveries: 1})
	defer tr.Close()

	started := make(chan struct{})
	stop := subscribe(t, tr, "billing", func(ctx context.Context, _ eventbus.Event[order]) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	publish(t, tr, order{ID: "interrompido"})
	<-started
	stop()
	publish(t, tr, order{ID: "offline"})

	got := make(chan string, 2)
	subscribe(t, tr, "billing", func(_ context.Context, e eventbus.Event[order]) error {
		got <- e.Payload.ID
		return nil
	})
	seen := map[string]bool{receive(t, got): true, receive(t, got): true}
	if !seen["interrompido"] || !seen["offline"] {
		t.Fatalf("recebidos = %v", seen)
	}
}

func TestFullGroupRejectsPublish(t *testing.T) {
	tr := New(Config{QueueSize: 1})
	defer tr.Close()
	stop := subscribe(t, tr, "billing", func(context.Context, eventbus.Event[order]) error { return nil })
	stop()

	publish(t, tr, order{})
	e, _ := eventbus.NewEnvelope("orders", eventbus.Event[order]{Type: "order.created"})
	if err := tr.Publish(context.Background(), e); err == nil {
		t.Fatal("esperava erro de grupo cheio")
	}
}
