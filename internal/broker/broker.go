// Package broker tem o que é comum aos transportes de broker
package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/thiagozs/go-eventbus"
)

// ErrClosed é retornado depois do Close do transporte
var ErrClosed = errors.New("transporte encerrado")

// Policy é a DeliveryPolicy com os defaults aplicados
type Policy struct{ eventbus.DeliveryPolicy }

// NewPolicy aplica os defaults
func NewPolicy(p eventbus.DeliveryPolicy) Policy {
	if p.MaxDeliveries <= 0 {
		p.MaxDeliveries = 5
	}
	if p.RedeliveryDelay <= 0 {
		p.RedeliveryDelay = time.Second
	}
	if p.AckTimeout <= 0 {
		p.AckTimeout = 30 * time.Second
	}
	return Policy{p}
}

// Handle decodifica a mensagem e roda o handler com prazo e recover.
// deliveries conta esta entrega.
func (p Policy) Handle(ctx context.Context, data []byte, deliveries int,
	h eventbus.EnvelopeHandler) (e eventbus.Envelope, err error) {
	if err := json.Unmarshal(data, &e); err != nil {
		return e, fmt.Errorf("%w: envelope inválido: %w", eventbus.ErrPermanent, err)
	}
	// Rede de segurança para mensagens que derrubam o processo antes do nack.
	// A folga cobre entregas interrompidas, que alguns brokers contam.
	if deliveries > 2*p.MaxDeliveries {
		return e, fmt.Errorf("%w: limite de entregas excedido", eventbus.ErrPermanent)
	}
	ctx, cancel := context.WithTimeout(ctx, p.AckTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic no handler: %v", r)
		}
	}()
	return e, h(ctx, e)
}

// Final indica que a mensagem deve ir para a dead letter
func (p Policy) Final(err error, deliveries int) bool {
	return errors.Is(err, eventbus.ErrPermanent) || deliveries >= p.MaxDeliveries
}

// Dead registra e notifica um evento já gravado na dead letter
func (p Policy) Dead(group string, e eventbus.Envelope, err error) {
	slog.Warn("evento enviado para a dead letter", "group", group,
		"type", e.Type, "id", e.ID, "error", err)
	if p.OnDeadLetter != nil {
		p.OnDeadLetter(group, e, err)
	}
}

// Encode valida e serializa um Envelope
func Encode(e eventbus.Envelope) ([]byte, error) {
	if err := ValidName("tipo", e.Type); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// ValidName recusa nomes que algum broker interpreta como curinga ou separador
func ValidName(kind, name string) error {
	if name == "" || strings.ContainsAny(name, " *>#{}:/\\\t\r\n") {
		return fmt.Errorf("%s inválido: %q", kind, name)
	}
	return nil
}

// ValidSubscription valida os argumentos de Subscribe
func ValidSubscription(topic, group string, h eventbus.EnvelopeHandler) error {
	if h == nil {
		return errors.New("handler é obrigatório")
	}
	return errors.Join(ValidName("topic", topic), ValidName("group", group))
}

// Sleep espera d; retorna false se ctx for cancelado antes
func Sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Consumers controla as goroutines de consumo de um transporte
type Consumers struct {
	mu      sync.Mutex
	closed  bool
	nextID  int
	cancels map[int]context.CancelFunc
	wg      sync.WaitGroup
}

type subscription struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Close para o consumo e aguarda o handler em execução.
// Não chame de dentro do próprio handler.
func (s *subscription) Close() error {
	s.cancel()
	<-s.done
	return nil
}

// Start roda o loop até o Close da inscrição, do transporte ou o cancelamento
// de ctx. cleanup roda depois do loop.
func (c *Consumers) Start(ctx context.Context, loop func(context.Context), cleanup func()) (io.Closer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		cleanup()
		return nil, ErrClosed
	}
	if c.cancels == nil {
		c.cancels = map[int]context.CancelFunc{}
	}
	ctx, cancel := context.WithCancel(ctx)
	c.nextID++
	id := c.nextID
	c.cancels[id] = cancel
	s := &subscription{cancel: cancel, done: make(chan struct{})}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer close(s.done)
		defer func() {
			c.mu.Lock()
			delete(c.cancels, id)
			c.mu.Unlock()
			cancel()
		}()
		defer cleanup()
		loop(ctx)
	}()
	return s, nil
}

// Closed indica se o transporte já foi encerrado
func (c *Consumers) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Close cancela todos os consumidores e aguarda
func (c *Consumers) Close() {
	c.mu.Lock()
	c.closed = true
	for _, cancel := range c.cancels {
		cancel()
	}
	c.mu.Unlock()
	c.wg.Wait()
}
