package eventbus

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
	"uuid"
)

// ErrShutdown marca, em DLQEvent.Err, os eventos aceitos que não foram
// concluídos porque o shutdown estourou o timeout.
var ErrShutdown = errors.New("eventbus encerrado antes de concluir o evento")

// Event representa um evento genérico com payload tipado
type Event[T any] struct {
	ID        string // identificador único, o mesmo em todas as tentativas
	Type      string
	Payload   T
	Timestamp time.Time
	Priority  int // 0 = normal, valores maiores = maior prioridade

	// Preenchidos apenas em eventos recebidos por um Transport
	Source  string // serviço que publicou
	Version int    // versão do schema do payload
}

// Handler é a função que processa eventos tipados
type Handler[T any] func(ctx context.Context, event Event[T]) error

// eventWrapper encapsula eventos de qualquer tipo para a queue interna
type eventWrapper struct {
	id        string
	eventType string
	payload   any
	timestamp time.Time
	priority  int
	seq       uint64 // ordem de publicação, desempata prioridades iguais
	resumeID  uint64 // retries retomam a partir do handler que falhou
	attempts  int    // tentativas já realizadas
	lastErr   error
}

// handlerFunc é um handler com o tipo já resolvido
type handlerFunc func(ctx context.Context, w eventWrapper) error

type handlerEntry struct {
	id uint64
	fn handlerFunc
}

// delayedRetry é um evento aguardando o backoff fora do worker
type delayedRetry struct {
	w     eventWrapper
	timer *time.Timer
}

// priorityQueue é uma heap: maior prioridade primeiro, FIFO dentro da mesma prioridade
type priorityQueue []eventWrapper

func (q priorityQueue) Len() int { return len(q) }
func (q priorityQueue) Less(i, j int) bool {
	if q[i].priority != q[j].priority {
		return q[i].priority > q[j].priority
	}
	return q[i].seq < q[j].seq
}
func (q priorityQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *priorityQueue) Push(x any)   { *q = append(*q, x.(eventWrapper)) }
func (q *priorityQueue) Pop() any {
	old := *q
	n := len(old)
	w := old[n-1]
	*q = old[:n-1]
	return w
}

// EventBus é o orquestrador central de eventos
type EventBus struct {
	handlers map[string][]handlerEntry
	nextID   uint64
	mu       sync.RWMutex

	qmu      sync.Mutex
	qcond    *sync.Cond
	queue    priorityQueue
	capacity int
	closed   bool
	seq      uint64
	delayed  map[uint64]delayedRetry // retries agendados, por seq
	inflight int                     // eventos em processamento
	aborted  bool                    // shutdown forçado

	workers    int
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	retries    int
	timeout    time.Duration
	backoff    time.Duration
	maxBackoff time.Duration
	dlqDropped atomic.Uint64
	onDLQDrop  func(DLQEvent)
	onFailure  func(DLQEvent)
	dlq        chan DLQEvent // Dead Letter Queue
	log        *slog.Logger
}

// Config para configurar o EventBus
type Config struct {
	Workers       int            // Número de workers no pool (default: 10)
	QueueSize     int            // Capacidade da queue (default: 100)
	Retries       int            // Retries extras após falha (default: 3; valor negativo desativa)
	DLQSize       int            // Tamanho da Dead Letter Queue (default: 50; valor negativo desativa)
	WorkerTimeout time.Duration  // Timeout por tentativa de processamento (default: 30s)
	RetryBackoff  time.Duration  // Base do backoff linear entre tentativas (default: 1s)
	MaxBackoff    time.Duration  // Teto do backoff, antes do jitter (default: 30s)
	OnDLQDrop     func(DLQEvent) // Chamado quando a DLQ está cheia e o evento é descartado (opcional)
	OnFailure     func(DLQEvent) // Chamado quando um evento esgota as tentativas, com ou sem DLQ (opcional)
	Logger        *slog.Logger   // Logger (default: slog.Default())
}

// NewEventBus cria uma nova instância do EventBus
func NewEventBus(config Config) *EventBus {
	if config.Workers <= 0 {
		config.Workers = 10
	}
	if config.QueueSize <= 0 {
		config.QueueSize = 100
	}
	if config.Retries == 0 {
		config.Retries = 3
	} else if config.Retries < 0 {
		config.Retries = 0
	}
	if config.DLQSize == 0 {
		config.DLQSize = 50
	}
	if config.WorkerTimeout <= 0 {
		config.WorkerTimeout = 30 * time.Second
	}
	if config.RetryBackoff <= 0 {
		config.RetryBackoff = time.Second
	}
	if config.MaxBackoff <= 0 {
		config.MaxBackoff = 30 * time.Second
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())

	bus := &EventBus{
		handlers:   make(map[string][]handlerEntry),
		capacity:   config.QueueSize,
		delayed:    make(map[uint64]delayedRetry),
		workers:    config.Workers,
		ctx:        ctx,
		cancel:     cancel,
		retries:    config.Retries,
		timeout:    config.WorkerTimeout,
		backoff:    config.RetryBackoff,
		maxBackoff: config.MaxBackoff,
		onDLQDrop:  config.OnDLQDrop,
		onFailure:  config.OnFailure,
		log:        config.Logger,
	}
	if config.DLQSize > 0 {
		bus.dlq = make(chan DLQEvent, config.DLQSize)
	}
	bus.qcond = sync.NewCond(&bus.qmu)

	bus.startWorkers()

	return bus
}

// Subscribe registra um handler tipado para um tipo de evento.
// Retorna uma função que remove o registro do handler.
func Subscribe[T any](eb *EventBus, eventType string, handler Handler[T]) (unsubscribe func()) {
	// Wrapper que faz o type assertion e chama o handler tipado
	wrappedHandler := func(ctx context.Context, w eventWrapper) error {
		typedPayload, ok := w.payload.(T)
		if !ok {
			return fmt.Errorf("falha ao converter payload para o tipo esperado")
		}

		return handler(ctx, Event[T]{
			ID:        w.id,
			Type:      eventType,
			Payload:   typedPayload,
			Timestamp: w.timestamp,
			Priority:  w.priority,
		})
	}

	eb.mu.Lock()
	defer eb.mu.Unlock()

	eb.nextID++
	id := eb.nextID
	eb.handlers[eventType] = append(eb.handlers[eventType], handlerEntry{id: id, fn: wrappedHandler})

	return func() {
		eb.mu.Lock()
		defer eb.mu.Unlock()

		entries := eb.handlers[eventType]
		for i, e := range entries {
			if e.id == id {
				eb.handlers[eventType] = append(entries[:i:i], entries[i+1:]...)
				break
			}
		}
		if len(eb.handlers[eventType]) == 0 {
			delete(eb.handlers, eventType)
		}
	}
}

// Publish envia um evento tipado para a queue (não bloqueante)
func Publish[T any](eb *EventBus, eventType string, payload T) error {
	return PublishWithPriority(eb, eventType, payload, 0)
}

// PublishWithPriority envia um evento tipado com prioridade.
// Eventos de maior prioridade são processados primeiro.
func PublishWithPriority[T any](eb *EventBus, eventType string,
	payload T, priority int) error {
	return PublishEvent(eb, Event[T]{Type: eventType, Payload: payload, Priority: priority})
}

// PublishEvent envia um evento preservando o ID e o Timestamp informados, para
// republicações (ex.: outbox) que o consumidor precisa reconhecer como
// duplicadas. Campos vazios são preenchidos. O barramento não deduplica.
func PublishEvent[T any](eb *EventBus, event Event[T]) error {
	if event.ID == "" {
		event.ID = uuid.NewV7().String()
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}
	return eb.enqueue(eventWrapper{
		id:        event.ID,
		eventType: event.Type,
		payload:   event.Payload,
		timestamp: event.Timestamp,
		priority:  event.Priority,
	})
}

func (eb *EventBus) enqueue(w eventWrapper) error {
	eb.qmu.Lock()
	defer eb.qmu.Unlock()

	if eb.closed {
		return errors.New("eventbus encerrado")
	}
	// Retries agendados ocupam capacidade, para a memória continuar limitada
	if len(eb.queue)+len(eb.delayed) >= eb.capacity {
		return errors.New("queue cheia, evento rejeitado")
	}

	eb.seq++
	w.seq = eb.seq
	heap.Push(&eb.queue, w)
	eb.qcond.Signal()
	return nil
}

// dequeue bloqueia até haver evento. Retorna false quando o bus foi encerrado
// e não resta nada pendente, ou quando o shutdown foi forçado.
func (eb *EventBus) dequeue() (eventWrapper, bool) {
	eb.qmu.Lock()
	defer eb.qmu.Unlock()

	for !eb.aborted && len(eb.queue) == 0 && !eb.drained() {
		eb.qcond.Wait()
	}
	if eb.aborted || len(eb.queue) == 0 {
		return eventWrapper{}, false
	}
	eb.inflight++
	return heap.Pop(&eb.queue).(eventWrapper), true
}

// drained indica que nenhum evento novo pode surgir. Exige qmu.
func (eb *EventBus) drained() bool {
	return eb.closed && len(eb.queue) == 0 && len(eb.delayed) == 0 && eb.inflight == 0
}

// done libera o evento em processamento e acorda os workers se o bus esvaziou
func (eb *EventBus) done() {
	eb.qmu.Lock()
	defer eb.qmu.Unlock()

	eb.inflight--
	if eb.drained() {
		eb.qcond.Broadcast()
	}
}

// startWorkers inicia o pool de workers
func (eb *EventBus) startWorkers() {
	for i := 0; i < eb.workers; i++ {
		eb.wg.Add(1)
		go eb.worker()
	}
}

// worker processa eventos da queue
func (eb *EventBus) worker() {
	defer eb.wg.Done()

	for {
		wrapper, ok := eb.dequeue()
		if !ok {
			return
		}
		eb.processEventWrapper(wrapper)
		eb.done()
	}
}

// dispatch executa os handlers do evento em ordem. Em caso de falha,
// guarda em w.resumeID o handler que falhou para que o retry não
// reexecute os que já tiveram sucesso.
func (eb *EventBus) dispatch(ctx context.Context, w *eventWrapper) error {
	eb.mu.RLock()
	entries := append([]handlerEntry(nil), eb.handlers[w.eventType]...)
	eb.mu.RUnlock()

	if len(entries) == 0 {
		return fmt.Errorf("nenhum handler registrado para evento: %s", w.eventType)
	}

	for _, e := range entries {
		if e.id < w.resumeID {
			continue
		}
		if err := eb.call(ctx, e.fn, *w); err != nil {
			w.resumeID = e.id
			return err
		}
	}
	return nil
}

// call executa um handler convertendo panic em erro, sujeito a retry e DLQ
func (eb *EventBus) call(ctx context.Context, fn handlerFunc, w eventWrapper) (err error) {
	defer func() {
		if r := recover(); r != nil {
			eb.log.Error("panic no handler",
				"type", w.eventType, "id", w.id, "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic no handler: %v", r)
		}
	}()
	return fn(ctx, w)
}

// retryDelay calcula o atraso antes da próxima tentativa: backoff linear
// limitado a maxBackoff, com jitter de até 20% para evitar thundering herd.
func (eb *EventBus) retryDelay(attempt int) time.Duration {
	d := time.Duration(attempt+1) * eb.backoff
	if d > eb.maxBackoff || d <= 0 {
		d = eb.maxBackoff
	}
	return d - time.Duration(rand.Int64N(int64(d)/5+1))
}

// processEventWrapper faz uma tentativa; em caso de falha agenda o retry ou,
// esgotadas as tentativas, registra a falha definitiva
func (eb *EventBus) processEventWrapper(wrapper eventWrapper) {
	ctx, cancel := context.WithTimeout(eb.ctx, eb.timeout)
	err := eb.dispatch(ctx, &wrapper)
	cancel()

	if err == nil {
		return
	}
	wrapper.attempts++
	wrapper.lastErr = err

	eb.log.Error("falha ao processar evento",
		"type", wrapper.eventType, "id", wrapper.id, "attempt", wrapper.attempts,
		"max_attempts", eb.retries+1, "error", err)

	if wrapper.attempts > eb.retries {
		eb.fail(wrapper, err)
		return
	}
	if !eb.scheduleRetry(wrapper) {
		eb.fail(wrapper, fmt.Errorf("%w: %w", ErrShutdown, err))
	}
}

// scheduleRetry agenda a próxima tentativa sem prender o worker.
// Retorna false se o shutdown já foi forçado.
func (eb *EventBus) scheduleRetry(w eventWrapper) bool {
	eb.qmu.Lock()
	defer eb.qmu.Unlock()

	if eb.aborted {
		return false
	}
	// o callback só consegue o lock depois que a entrada foi registrada
	timer := time.AfterFunc(eb.retryDelay(w.attempts-1), func() { eb.requeue(w.seq) })
	eb.delayed[w.seq] = delayedRetry{w: w, timer: timer}
	return true
}

// requeue devolve à queue um retry cujo backoff terminou
func (eb *EventBus) requeue(seq uint64) {
	eb.qmu.Lock()
	defer eb.qmu.Unlock()

	r, ok := eb.delayed[seq]
	if !ok {
		return
	}
	delete(eb.delayed, seq)
	heap.Push(&eb.queue, r.w)
	eb.qcond.Signal()
}

// abort interrompe o processamento e devolve tudo que ainda não começou
func (eb *EventBus) abort() []eventWrapper {
	eb.qmu.Lock()
	defer eb.qmu.Unlock()

	eb.aborted = true
	pending := make([]eventWrapper, 0, len(eb.queue)+len(eb.delayed))
	for len(eb.queue) > 0 {
		pending = append(pending, heap.Pop(&eb.queue).(eventWrapper))
	}
	for seq, r := range eb.delayed {
		r.timer.Stop()
		pending = append(pending, r.w)
		delete(eb.delayed, seq)
	}
	eb.qcond.Broadcast()
	return pending
}

// fail registra a falha definitiva: OnFailure e DLQ
func (eb *EventBus) fail(w eventWrapper, err error) {
	ev := DLQEvent{
		ID:        w.id,
		Type:      w.eventType,
		Payload:   w.payload,
		Timestamp: w.timestamp,
		Err:       err,
		Attempts:  w.attempts,
	}
	if eb.onFailure != nil {
		eb.onFailure(ev)
	}
	if eb.dlq == nil {
		eb.log.Warn("evento falhou (DLQ desativada)", "type", w.eventType, "id", w.id, "error", err)
		return
	}
	select {
	case eb.dlq <- ev:
		eb.log.Warn("evento enviado para a DLQ", "type", w.eventType, "id", w.id)
	default:
		eb.dlqDropped.Add(1)
		eb.log.Error("DLQ cheia, evento perdido", "type", w.eventType, "id", w.id)
		if eb.onDLQDrop != nil {
			eb.onDLQDrop(ev)
		}
	}
}

// DLQEvent representa um evento que esgotou as tentativas de processamento
type DLQEvent struct {
	ID        string
	Type      string
	Payload   any
	Timestamp time.Time
	Err       error // último erro retornado
	Attempts  int   // total de tentativas realizadas
}

// GetDLQ retorna o canal da Dead Letter Queue (somente leitura);
// é nil quando a DLQ está desativada (DLQSize negativo)
func (eb *EventBus) GetDLQ() <-chan DLQEvent {
	return eb.dlq
}

// Shutdown encerra o EventBus gracefully: deixa de aceitar eventos,
// processa os pendentes e aguarda os workers até o timeout. Se o
// timeout estourar, os handlers em execução são cancelados e os eventos na
// queue ou aguardando retry vão para OnFailure/DLQ com ErrShutdown.
func (eb *EventBus) Shutdown(timeout time.Duration) error {
	eb.log.Info("iniciando shutdown do EventBus")

	eb.qmu.Lock()
	eb.closed = true
	eb.qcond.Broadcast()
	eb.qmu.Unlock()

	done := make(chan struct{})
	go func() {
		eb.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
		eb.cancel()
		eb.log.Info("EventBus encerrado com sucesso")
		return nil
	case <-timer.C:
		pending := eb.abort()
		eb.cancel()
		for _, w := range pending {
			err := ErrShutdown
			if w.lastErr != nil {
				err = fmt.Errorf("%w: %w", ErrShutdown, w.lastErr)
			}
			eb.fail(w, err)
		}
		return errors.New("timeout ao encerrar EventBus")
	}
}

// Stats retorna estatísticas do EventBus
func (eb *EventBus) Stats() map[string]any {
	eb.mu.RLock()
	handlerCount := 0
	for _, handlers := range eb.handlers {
		handlerCount += len(handlers)
	}
	typesCount := len(eb.handlers)
	eb.mu.RUnlock()

	eb.qmu.Lock()
	queueSize := len(eb.queue)
	retryPending := len(eb.delayed)
	eb.qmu.Unlock()

	return map[string]any{
		"handlers_registrados": handlerCount,
		"eventos_tipos":        typesCount,
		"queue_size":           queueSize,
		"retry_pending":        retryPending,
		"dlq_size":             len(eb.dlq),
		"dlq_dropped":          eb.dlqDropped.Load(),
		"workers":              eb.workers,
	}
}
