package eventbus

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Test structs
type TestEvent struct {
	Message string
	Value   int
}

type MultiEvent struct {
	ID string
}

func TestNewEventBus(t *testing.T) {
	config := Config{
		Workers:   5,
		QueueSize: 50,
		Retries:   3,
	}

	bus := NewEventBus(config)

	if bus == nil {
		t.Fatal("EventBus não deveria ser nil")
	}

	if bus.workers != 5 {
		t.Errorf("Esperado 5 workers, got %d", bus.workers)
	}

	bus.Shutdown(1 * time.Second)
}

func TestSubscribeAndPublish(t *testing.T) {
	bus := NewEventBus(Config{Workers: 2, QueueSize: 10})
	defer bus.Shutdown(2 * time.Second)

	var wg sync.WaitGroup
	wg.Add(1)

	received := false
	Subscribe(bus, "test.event", func(ctx context.Context, event Event[TestEvent]) error {
		received = true
		if event.Type != "test.event" {
			t.Errorf("Esperado type 'test.event', got '%s'", event.Type)
		}
		if event.Payload.Message != "hello" {
			t.Errorf("Esperado message 'hello', got '%s'", event.Payload.Message)
		}
		wg.Done()
		return nil
	})

	err := Publish(bus, "test.event", TestEvent{Message: "hello", Value: 42})
	if err != nil {
		t.Fatalf("Erro ao publicar: %v", err)
	}

	wg.Wait()

	if !received {
		t.Error("Handler não foi executado")
	}
}

func TestMultipleHandlers(t *testing.T) {
	bus := NewEventBus(Config{Workers: 2, QueueSize: 10})
	defer bus.Shutdown(2 * time.Second)

	var wg sync.WaitGroup
	wg.Add(2)

	count := 0
	var mu sync.Mutex

	handler := func(ctx context.Context, event Event[MultiEvent]) error {
		mu.Lock()
		count++
		mu.Unlock()
		wg.Done()
		return nil
	}

	Subscribe(bus, "multi.event", handler)
	Subscribe(bus, "multi.event", handler)

	Publish(bus, "multi.event", MultiEvent{ID: "123"})

	wg.Wait()

	if count != 2 {
		t.Errorf("Esperado 2 handlers executados, got %d", count)
	}
}

func TestRetryLogic(t *testing.T) {
	bus := NewEventBus(Config{
		Workers:   1,
		QueueSize: 10,
		Retries:   2, // Vai tentar: 1 inicial + 2 retries = 3 total
	})
	defer bus.Shutdown(3 * time.Second)

	attempts := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(1)

	Subscribe(bus, "retry.event", func(ctx context.Context, event Event[TestEvent]) error {
		mu.Lock()
		attempts++
		isLast := attempts == 3
		mu.Unlock()

		if isLast {
			wg.Done()
		}
		return errors.New("simulated error")
	})

	Publish(bus, "retry.event", TestEvent{Message: "test"})

	// Aguarda completar todas as tentativas
	wg.Wait()

	mu.Lock()
	finalAttempts := attempts
	mu.Unlock()

	// Config.Retries = 2 significa: 1 tentativa inicial + 2 retries = 3 total
	expected := 3
	if finalAttempts != expected {
		t.Errorf("Esperado exatamente %d tentativas, got %d", expected, finalAttempts)
	}
}

func TestDeadLetterQueue(t *testing.T) {
	bus := NewEventBus(Config{
		Workers:   1,
		QueueSize: 10,
		Retries:   1, // 1 inicial + 1 retry = 2 tentativas
		DLQSize:   5,
	})
	defer bus.Shutdown(3 * time.Second)

	var wg sync.WaitGroup
	wg.Add(1)

	attempts := 0
	var mu sync.Mutex

	// Handler que sempre falha
	Subscribe(bus, "dlq.event", func(ctx context.Context, event Event[TestEvent]) error {
		mu.Lock()
		attempts++
		mu.Unlock()
		return errors.New("always fails")
	})

	// Monitora DLQ
	go func() {
		dlq := bus.GetDLQ()
		dlqEvent := <-dlq
		if dlqEvent.Type != "dlq.event" {
			t.Errorf("Esperado evento 'dlq.event' na DLQ, got '%s'", dlqEvent.Type)
		}

		// Verifica que tentou o número correto de vezes
		mu.Lock()
		finalAttempts := attempts
		mu.Unlock()

		if finalAttempts != 2 {
			t.Errorf("Esperado 2 tentativas antes da DLQ, got %d", finalAttempts)
		}

		wg.Done()
	}()

	Publish(bus, "dlq.event", TestEvent{Message: "fail"})

	wg.Wait()
}

func TestPriorityEvents(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, QueueSize: 10})
	defer bus.Shutdown(2 * time.Second)

	var wg sync.WaitGroup
	wg.Add(2)

	// Registra handlers para os eventos
	Subscribe(bus, "high.priority", func(ctx context.Context, event Event[TestEvent]) error {
		wg.Done()
		return nil
	})

	Subscribe(bus, "normal.priority", func(ctx context.Context, event Event[TestEvent]) error {
		wg.Done()
		return nil
	})

	err := PublishWithPriority(bus, "high.priority", TestEvent{Message: "important"}, 10)
	if err != nil {
		t.Fatalf("Erro ao publicar evento com prioridade: %v", err)
	}

	err = Publish(bus, "normal.priority", TestEvent{Message: "regular"})
	if err != nil {
		t.Fatalf("Erro ao publicar evento normal: %v", err)
	}

	wg.Wait()
}

func TestPriorityOrdering(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, QueueSize: 10})
	defer bus.Shutdown(2 * time.Second)

	block := make(chan struct{})
	var mu sync.Mutex
	var order []int
	var wg sync.WaitGroup
	wg.Add(4)

	Subscribe(bus, "p", func(ctx context.Context, e Event[int]) error {
		defer wg.Done()
		if e.Payload == 0 {
			<-block // segura o único worker até a queue ser preenchida
			return nil
		}
		mu.Lock()
		order = append(order, e.Payload)
		mu.Unlock()
		return nil
	})

	Publish(bus, "p", 0)
	time.Sleep(50 * time.Millisecond)
	PublishWithPriority(bus, "p", 1, 1)
	PublishWithPriority(bus, "p", 2, 5)
	PublishWithPriority(bus, "p", 3, 5)
	close(block)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 3 || order[0] != 2 || order[1] != 3 || order[2] != 1 {
		t.Errorf("ordem esperada [2 3 1], got %v", order)
	}
}

func TestUnsubscribe(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, Retries: -1})
	defer bus.Shutdown(2 * time.Second)

	unsub := Subscribe(bus, "u", func(ctx context.Context, e Event[int]) error { return nil })
	unsub()

	if got := bus.Stats()["handlers_registrados"]; got != 0 {
		t.Errorf("esperado 0 handlers, got %v", got)
	}
}

func TestRetryResumesFailedHandler(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, Retries: 1})
	defer bus.Shutdown(5 * time.Second)

	var first, second int
	var mu sync.Mutex
	done := make(chan struct{})

	Subscribe(bus, "r", func(ctx context.Context, e Event[int]) error {
		mu.Lock()
		first++
		mu.Unlock()
		return nil
	})
	Subscribe(bus, "r", func(ctx context.Context, e Event[int]) error {
		mu.Lock()
		defer mu.Unlock()
		second++
		if second == 1 {
			return errors.New("falha transitória")
		}
		close(done)
		return nil
	})

	Publish(bus, "r", 1)
	<-done

	mu.Lock()
	defer mu.Unlock()
	if first != 1 || second != 2 {
		t.Errorf("esperado first=1 second=2, got first=%d second=%d", first, second)
	}
}

func TestPublishAfterShutdown(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1})
	bus.Shutdown(time.Second)
	if err := Publish(bus, "x", 1); err == nil {
		t.Error("esperado erro ao publicar após shutdown")
	}
}

func TestShutdownDrainsQueue(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, QueueSize: 10})
	var mu sync.Mutex
	n := 0
	Subscribe(bus, "d", func(ctx context.Context, e Event[int]) error {
		mu.Lock()
		n++
		mu.Unlock()
		return nil
	})
	for i := 0; i < 5; i++ {
		Publish(bus, "d", i)
	}
	if err := bus.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if n != 5 {
		t.Errorf("esperado 5 eventos processados, got %d", n)
	}
}

func TestStats(t *testing.T) {
	bus := NewEventBus(Config{Workers: 5, QueueSize: 100})
	defer bus.Shutdown(1 * time.Second)

	Subscribe(bus, "event1", func(ctx context.Context, event Event[TestEvent]) error { return nil })
	Subscribe(bus, "event2", func(ctx context.Context, event Event[TestEvent]) error { return nil })
	Subscribe(bus, "event2", func(ctx context.Context, event Event[TestEvent]) error { return nil })

	stats := bus.Stats()

	if stats["workers"] != 5 {
		t.Errorf("Esperado 5 workers, got %v", stats["workers"])
	}

	if stats["eventos_tipos"] != 2 {
		t.Errorf("Esperado 2 tipos de eventos, got %v", stats["eventos_tipos"])
	}

	if stats["handlers_registrados"] != 3 {
		t.Errorf("Esperado 3 handlers, got %v", stats["handlers_registrados"])
	}
}

func TestGracefulShutdown(t *testing.T) {
	bus := NewEventBus(Config{Workers: 2, QueueSize: 10})

	var wg sync.WaitGroup
	wg.Add(1)

	Subscribe(bus, "shutdown.event", func(ctx context.Context, event Event[TestEvent]) error {
		time.Sleep(500 * time.Millisecond)
		wg.Done()
		return nil
	})

	Publish(bus, "shutdown.event", TestEvent{Message: "test"})

	err := bus.Shutdown(2 * time.Second)
	if err != nil {
		t.Errorf("Erro no shutdown: %v", err)
	}

	wg.Wait()
}

func TestQueueFull(t *testing.T) {
	bus := NewEventBus(Config{
		Workers:   1, // Precisa de pelo menos 1 worker
		QueueSize: 2,
		Retries:   0, // Sem retries
	})

	// Registra um handler que bloqueia para manter a queue cheia
	blockChan := make(chan struct{})
	Subscribe(bus, "event", func(ctx context.Context,
		event Event[TestEvent]) error {
		<-blockChan // Bloqueia até liberarmos
		return nil
	})

	// Publica eventos para encher a queue
	// Worker vai pegar o primeiro e bloquear
	// Os próximos 2 vão encher o buffer da queue (size=2)
	err1 := Publish(bus, "event", TestEvent{Message: "1"})
	if err1 != nil {
		t.Fatalf("Erro ao publicar primeiro evento: %v", err1)
	}

	// Aguarda um pouco para o worker pegar o primeiro
	time.Sleep(50 * time.Millisecond)

	err2 := Publish(bus, "event", TestEvent{Message: "2"})
	if err2 != nil {
		t.Fatalf("Erro ao publicar segundo evento: %v", err2)
	}

	err3 := Publish(bus, "event", TestEvent{Message: "3"})
	if err3 != nil {
		t.Fatalf("Erro ao publicar terceiro evento: %v", err3)
	}

	// Agora a queue está cheia (worker bloqueado + 2 no buffer)
	// Este deve falhar
	err := Publish(bus, "event", TestEvent{Message: "4"})
	if err == nil {
		t.Error("Esperado erro ao publicar com queue cheia")
	}

	// Libera o bloqueio e faz shutdown
	close(blockChan)
	bus.Shutdown(2 * time.Second)
}

func BenchmarkPublish(b *testing.B) {
	bus := NewEventBus(Config{Workers: 10, QueueSize: 1000})
	defer bus.Shutdown(5 * time.Second)

	Subscribe(bus, "bench.event", func(ctx context.Context,
		event Event[TestEvent]) error {
		return nil
	})

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Publish(bus, "bench.event", TestEvent{Message: "bench", Value: i})
	}
}

func BenchmarkConcurrentPublish(b *testing.B) {
	bus := NewEventBus(Config{Workers: 10, QueueSize: 10000})
	defer bus.Shutdown(5 * time.Second)

	Subscribe(bus, "bench.event", func(ctx context.Context,
		event Event[TestEvent]) error {
		return nil
	})

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			Publish(bus, "bench.event", TestEvent{Message: "bench", Value: i})
			i++
		}
	})
}

func TestDLQFullNotifiesDrop(t *testing.T) {
	var dropped atomic.Int32
	bus := NewEventBus(Config{
		Workers: 1, Retries: -1, DLQSize: 1,
		OnDLQDrop: func(DLQEvent) { dropped.Add(1) },
	})
	Subscribe(bus, "fail", func(ctx context.Context, e Event[int]) error { return errors.New("x") })
	for i := 0; i < 3; i++ {
		Publish(bus, "fail", i)
	}
	if err := bus.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if dropped.Load() != 2 || bus.Stats()["dlq_dropped"].(uint64) != 2 {
		t.Fatalf("esperava 2 descartes, callback=%d stats=%v", dropped.Load(), bus.Stats()["dlq_dropped"])
	}
}

func TestDLQDisabledNotifiesFailure(t *testing.T) {
	var failed atomic.Int32
	bus := NewEventBus(Config{
		Workers: 1, Retries: -1, DLQSize: -1,
		OnFailure: func(DLQEvent) { failed.Add(1) },
	})
	Subscribe(bus, "fail", func(ctx context.Context, e Event[int]) error { return errors.New("x") })
	for i := 0; i < 3; i++ {
		Publish(bus, "fail", i)
	}
	if err := bus.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if bus.GetDLQ() != nil || failed.Load() != 3 || bus.Stats()["dlq_dropped"].(uint64) != 0 {
		t.Fatalf("falhas=%d dlq=%v dropped=%v", failed.Load(), bus.GetDLQ(), bus.Stats()["dlq_dropped"])
	}
}

func TestHandlerPanicGoesToDLQ(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, Retries: 1, RetryBackoff: time.Millisecond})
	defer bus.Shutdown(time.Second)
	Subscribe(bus, "boom", func(context.Context, Event[int]) error { panic("kaboom") })
	Publish(bus, "boom", 1)

	select {
	case ev := <-bus.GetDLQ():
		if ev.Attempts != 2 || !strings.Contains(ev.Err.Error(), "kaboom") {
			t.Fatalf("DLQ inesperada: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("evento não chegou na DLQ")
	}
}

func TestBackoffDoesNotHoldWorker(t *testing.T) {
	bus := NewEventBus(Config{Workers: 1, Retries: 1, RetryBackoff: time.Hour, MaxBackoff: time.Hour})
	defer bus.Shutdown(10 * time.Millisecond)
	ok := make(chan struct{})
	Subscribe(bus, "fail", func(context.Context, Event[int]) error { return errors.New("x") })
	Subscribe(bus, "ok", func(context.Context, Event[int]) error { close(ok); return nil })
	Publish(bus, "fail", 1)
	Publish(bus, "ok", 2)

	select {
	case <-ok:
	case <-time.After(time.Second):
		t.Fatal("worker preso no backoff")
	}
}

func TestForcedShutdownReportsPendingEvents(t *testing.T) {
	var mu sync.Mutex
	failed := map[string]error{}
	bus := NewEventBus(Config{
		Workers: 1, Retries: 1, RetryBackoff: time.Hour, MaxBackoff: time.Hour,
		OnFailure: func(d DLQEvent) {
			mu.Lock()
			defer mu.Unlock()
			failed[d.ID] = d.Err
		},
	})
	started := make(chan struct{})
	Subscribe(bus, "retry", func(context.Context, Event[int]) error { return errors.New("x") })
	Subscribe(bus, "slow", func(ctx context.Context, _ Event[int]) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	PublishEvent(bus, Event[int]{ID: "retrying", Type: "retry"})
	PublishEvent(bus, Event[int]{ID: "running", Type: "slow"})
	<-started
	PublishEvent(bus, Event[int]{ID: "queued", Type: "slow"})

	if err := bus.Shutdown(10 * time.Millisecond); err == nil {
		t.Fatal("esperava timeout")
	}
	bus.wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{"retrying", "running", "queued"} {
		if !errors.Is(failed[id], ErrShutdown) {
			t.Errorf("%s: erro = %v", id, failed[id])
		}
	}
}

func TestShutdownDrainsPendingRetries(t *testing.T) {
	bus := NewEventBus(Config{Workers: 2, Retries: 2, RetryBackoff: 20 * time.Millisecond})
	var ids []string
	Subscribe(bus, "flaky", func(_ context.Context, e Event[int]) error {
		ids = append(ids, e.ID) // tentativas do mesmo evento são sequenciais
		if len(ids) < 3 {
			return errors.New("x")
		}
		return nil
	})
	Publish(bus, "flaky", 1)

	if err := bus.Shutdown(time.Second); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 || ids[0] == "" || ids[0] != ids[2] {
		t.Fatalf("tentativas = %v", ids)
	}
}
