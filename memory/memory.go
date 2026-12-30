// Package memory implementa um eventbus.Transport em memória, para testes e
// desenvolvimento. Não persiste nada nem atravessa processos.
package memory

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/thiagozs/go-eventbus"
)

var _ eventbus.Transport = (*Transport)(nil)

// Config do transporte em memória
type Config struct {
	QueueSize       int           // pendentes por grupo (default: 1000)
	MaxDeliveries   int           // entregas antes da dead letter (default: 5)
	RedeliveryDelay time.Duration // espera antes de reentregar (default: 1s)
	AckTimeout      time.Duration // prazo do handler (default: 30s)
	// OnDeadLetter recebe o que esgotou as entregas ou falhou de forma
	// permanente. Sem ele, o evento é apenas registrado no log e descartado.
	OnDeadLetter func(group string, e eventbus.Envelope, err error)
}

type message struct {
	envelope   eventbus.Envelope
	deliveries int
}

type groupKey struct{ topic, group string }

// group sobrevive aos consumidores: eventos publicados enquanto nenhum está
// ativo ficam pendentes, como em um consumidor durável
type group struct {
	pending []message
	delayed int           // reentregas aguardando
	ready   chan struct{} // fechado e recriado quando chega algo
}

func (g *group) push(m message) {
	g.pending = append(g.pending, m)
	close(g.ready)
	g.ready = make(chan struct{})
}

// Transport em memória
type Transport struct {
	config Config
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	groups map[groupKey]*group
	closed bool
	wg     sync.WaitGroup
}

// New cria um transporte em memória
func New(config Config) *Transport {
	if config.QueueSize <= 0 {
		config.QueueSize = 1000
	}
	if config.MaxDeliveries <= 0 {
		config.MaxDeliveries = 5
	}
	if config.RedeliveryDelay <= 0 {
		config.RedeliveryDelay = time.Second
	}
	if config.AckTimeout <= 0 {
		config.AckTimeout = 30 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Transport{config: config, ctx: ctx, cancel: cancel, groups: map[groupKey]*group{}}
}

// Publish entrega uma cópia a cada grupo inscrito no tópico e.Type. Grupos
// criados depois não recebem o evento. Se algum grupo estiver cheio, nenhum recebe.
func (t *Transport) Publish(ctx context.Context, e eventbus.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return errors.New("transporte encerrado")
	}
	var targets []*group
	for key, g := range t.groups {
		if key.topic != e.Type {
			continue
		}
		if len(g.pending)+g.delayed >= t.config.QueueSize {
			return fmt.Errorf("grupo %s cheio, evento rejeitado", key.group)
		}
		targets = append(targets, g)
	}
	for _, g := range targets {
		clone := e
		clone.Payload = bytes.Clone(e.Payload)
		g.push(message{envelope: clone})
	}
	return nil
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

// Subscribe inicia um consumidor. Cada chamada processa um evento por vez;
// para paralelizar, inscreva-se várias vezes no mesmo grupo.
func (t *Transport) Subscribe(ctx context.Context, topic, name string,
	h eventbus.EnvelopeHandler) (io.Closer, error) {
	if topic == "" || name == "" || h == nil {
		return nil, errors.New("topic, group e handler são obrigatórios")
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil, errors.New("transporte encerrado")
	}
	key := groupKey{topic, name}
	g := t.groups[key]
	if g == nil {
		g = &group{ready: make(chan struct{})}
		t.groups[key] = g
	}

	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.ctx, cancel)
	s := &subscription{cancel: cancel, done: make(chan struct{})}
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		defer close(s.done)
		defer stop()
		defer cancel()
		t.consume(ctx, name, g, h)
	}()
	return s, nil
}

func (t *Transport) consume(ctx context.Context, name string, g *group, h eventbus.EnvelopeHandler) {
	for ctx.Err() == nil {
		t.mu.Lock()
		if len(g.pending) == 0 {
			ready := g.ready
			t.mu.Unlock()
			select {
			case <-ready:
			case <-ctx.Done():
			}
			continue
		}
		m := g.pending[0]
		g.pending = g.pending[1:]
		t.mu.Unlock()

		t.deliver(ctx, name, g, m, h)
	}
}

func (t *Transport) deliver(ctx context.Context, name string, g *group, m message, h eventbus.EnvelopeHandler) {
	m.deliveries++
	handlerCtx, cancel := context.WithTimeout(ctx, t.config.AckTimeout)
	defer cancel()

	// o handler recebe uma cópia: alterações não chegam à reentrega
	envelope := m.envelope
	envelope.Payload = bytes.Clone(m.envelope.Payload)
	err := call(handlerCtx, h, envelope)
	if err == nil {
		return
	}
	// Interrompido pelo Close: devolve sem contar a entrega
	if ctx.Err() != nil {
		m.deliveries--
		t.mu.Lock()
		g.push(m)
		t.mu.Unlock()
		return
	}
	if errors.Is(err, eventbus.ErrPermanent) || m.deliveries >= t.config.MaxDeliveries {
		if t.config.OnDeadLetter != nil {
			t.config.OnDeadLetter(name, m.envelope, err)
		} else {
			slog.Error("evento descartado", "group", name,
				"type", m.envelope.Type, "id", m.envelope.ID, "error", err)
		}
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	g.delayed++
	time.AfterFunc(t.config.RedeliveryDelay, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		g.delayed--
		g.push(m)
	})
}

func call(ctx context.Context, h eventbus.EnvelopeHandler, e eventbus.Envelope) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic no handler: %v", r)
		}
	}()
	return h(ctx, e)
}

// Close encerra todos os consumidores e descarta o que estiver pendente
func (t *Transport) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()

	t.cancel()
	t.wg.Wait()
	return nil
}
