package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"time"
	"uuid"
)

// Envelope é o formato de um evento trocado entre serviços
type Envelope struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Source    string          `json:"source"`
	Version   int             `json:"version"`
	Timestamp time.Time       `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

// EnvelopeHandler processa um Envelope. nil confirma a entrega (ack); erro a
// recusa (nack) e o transporte reentrega. Um erro com ErrPermanent não deve ser
// reentregue.
type EnvelopeHandler func(ctx context.Context, e Envelope) error

// Transport leva eventos entre serviços.
//
// Cada grupo inscrito em um tópico recebe uma cópia de cada evento; dentro do
// grupo, os consumidores dividem as entregas. A entrega é "ao menos uma vez":
// o handler precisa ser idempotente, usando o ID para reconhecer duplicatas.
type Transport interface {
	// Publish retorna nil quando o transporte aceitou o evento
	Publish(ctx context.Context, e Envelope) error
	// Subscribe consome o tópico até o Close ou o cancelamento de ctx
	Subscribe(ctx context.Context, topic, group string, h EnvelopeHandler) (io.Closer, error)
}

// ErrPermanent marca falhas que uma reentrega não resolve
var ErrPermanent = errors.New("falha permanente")

// NewEnvelope serializa um evento em JSON. ID, Timestamp e Version vazios são
// preenchidos; informe o ID ao republicar (ex.: outbox).
// Priority não é transportada.
func NewEnvelope[T any](source string, event Event[T]) (Envelope, error) {
	if event.Type == "" {
		return Envelope{}, errors.New("evento sem tipo")
	}
	payload, err := json.Marshal(event.Payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("serializar %s: %w", event.Type, err)
	}
	if event.ID == "" {
		event.ID = uuid.NewV7().String()
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}
	if event.Version == 0 {
		event.Version = 1
	}
	return Envelope{
		ID:        event.ID,
		Type:      event.Type,
		Source:    source,
		Version:   event.Version,
		Timestamp: event.Timestamp,
		Payload:   payload,
	}, nil
}

// Decode converte um Envelope em evento tipado.
// Payload inválido retorna um erro com ErrPermanent.
func Decode[T any](e Envelope) (Event[T], error) {
	event := Event[T]{
		ID:        e.ID,
		Type:      e.Type,
		Source:    e.Source,
		Version:   e.Version,
		Timestamp: e.Timestamp,
	}
	if err := json.Unmarshal(e.Payload, &event.Payload); err != nil {
		return event, fmt.Errorf("%w: decodificar %s: %w", ErrPermanent, e.Type, err)
	}
	return event, nil
}

// SubscribeRemote registra um handler tipado em um Transport. O handler roda
// antes do ack, sem passar pela queue do EventBus. Panic vira erro.
func SubscribeRemote[T any](ctx context.Context, t Transport, topic, group string,
	handler Handler[T]) (io.Closer, error) {
	return t.Subscribe(ctx, topic, group, func(ctx context.Context, e Envelope) (err error) {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("panic no handler",
					"type", e.Type, "id", e.ID, "panic", r, "stack", string(debug.Stack()))
				err = fmt.Errorf("panic no handler: %v", r)
			}
		}()
		event, err := Decode[T](e)
		if err != nil {
			return err
		}
		return handler(ctx, event)
	})
}
