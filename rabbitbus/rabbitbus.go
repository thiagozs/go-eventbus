// Package rabbitbus implementa eventbus.Transport sobre RabbitMQ.
//
// Os eventos vão para um exchange topic. Cada grupo tem, por tópico, uma quorum
// queue <group>.<topic>, uma fila de espera para reentrega e uma dead letter
// <group>.<topic>.dead. Sem nenhum grupo inscrito, o evento é descartado.
package rabbitbus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/broker"
)

var _ eventbus.Transport = (*Transport)(nil)

const deliveriesHeader = "x-eventbus-deliveries"

// Config do transporte
type Config struct {
	// URL aceita credenciais e amqps:// para TLS
	URL      string // default: amqp://guest:guest@127.0.0.1:5672/
	Exchange string // default: eventbus
	Delivery eventbus.DeliveryPolicy
}

// Transport sobre RabbitMQ. Reconecta quando a conexão cai.
type Transport struct {
	config    Config
	policy    broker.Policy
	consumers broker.Consumers

	connMu sync.Mutex
	conn   *amqp.Connection
	closed bool

	pubMu sync.Mutex
	pub   *amqp.Channel // canal com publisher confirms
}

// New conecta e declara o exchange
func New(_ context.Context, config Config) (*Transport, error) {
	if config.URL == "" {
		config.URL = "amqp://guest:guest@127.0.0.1:5672/"
	}
	if config.Exchange == "" {
		config.Exchange = "eventbus"
	}
	t := &Transport{config: config, policy: broker.NewPolicy(config.Delivery)}
	ch, err := t.channel()
	if err != nil {
		t.Close()
		return nil, err
	}
	return t, ch.Close()
}

// channel abre um canal, reconectando se preciso, e garante o exchange
func (t *Transport) channel() (*amqp.Channel, error) {
	t.connMu.Lock()
	defer t.connMu.Unlock()

	if t.closed {
		return nil, broker.ErrClosed
	}
	if t.conn == nil || t.conn.IsClosed() {
		conn, err := amqp.Dial(t.config.URL)
		if err != nil {
			return nil, err
		}
		t.conn = conn
	}
	ch, err := t.conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.ExchangeDeclare(t.config.Exchange, "topic", true, false, false, false, nil); err != nil {
		ch.Close()
		return nil, err
	}
	return ch, nil
}

// send publica e aguarda a confirmação do broker
func (t *Transport) send(ctx context.Context, exchange, key string, msg amqp.Publishing) error {
	t.pubMu.Lock()
	defer t.pubMu.Unlock()

	if t.pub == nil || t.pub.IsClosed() {
		ch, err := t.channel()
		if err != nil {
			return err
		}
		if err := ch.Confirm(false); err != nil {
			ch.Close()
			return err
		}
		t.pub = ch
	}
	msg.DeliveryMode = amqp.Persistent
	msg.ContentType = "application/json"
	confirm, err := t.pub.PublishWithDeferredConfirmWithContext(ctx, exchange, key, false, false, msg)
	if err != nil {
		return err
	}
	ack, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ack {
		return errors.New("publicação recusada pelo broker")
	}
	return nil
}

// Publish retorna nil quando o broker confirmou o evento
func (t *Transport) Publish(ctx context.Context, e eventbus.Envelope) error {
	if t.consumers.Closed() {
		return broker.ErrClosed
	}
	data, err := broker.Encode(e)
	if err != nil {
		return err
	}
	return t.send(ctx, t.config.Exchange, e.Type, amqp.Publishing{MessageId: e.ID, Body: data})
}

type session struct {
	ch         *amqp.Channel
	deliveries <-chan amqp.Delivery
}

type queues struct{ main, retry, dead string }

func (t *Transport) open(topic string, q queues) (session, error) {
	ch, err := t.channel()
	if err != nil {
		return session{}, err
	}
	s := session{ch: ch}
	err = func() error {
		quorum := amqp.Table{"x-queue-type": "quorum"}
		for _, name := range []string{q.main, q.dead} {
			if _, err := ch.QueueDeclare(name, true, false, false, false, quorum); err != nil {
				return err
			}
		}
		// a espera expira e devolve a mensagem só para a fila deste grupo
		if _, err := ch.QueueDeclare(q.retry, true, false, false, false, amqp.Table{
			"x-queue-type":              "quorum",
			"x-message-ttl":             t.policy.RedeliveryDelay.Milliseconds(),
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": q.main,
		}); err != nil {
			return err
		}
		if err := ch.QueueBind(q.main, topic, t.config.Exchange, false, nil); err != nil {
			return err
		}
		if err := ch.Qos(1, 0, false); err != nil {
			return err
		}
		s.deliveries, err = ch.Consume(q.main, "", false, false, false, false, nil)
		return err
	}()
	if err != nil {
		ch.Close()
		return session{}, err
	}
	return s, nil
}

// Subscribe inicia um consumidor do grupo
func (t *Transport) Subscribe(ctx context.Context, topic, group string,
	h eventbus.EnvelopeHandler) (io.Closer, error) {
	if err := broker.ValidSubscription(topic, group, h); err != nil {
		return nil, err
	}
	name := group + "." + topic
	q := queues{
		main:  name,
		retry: fmt.Sprintf("%s.retry.%d", name, t.policy.RedeliveryDelay.Milliseconds()),
		dead:  name + ".dead",
	}
	s, err := t.open(topic, q)
	if err != nil {
		return nil, fmt.Errorf("inscrever %s: %w", name, err)
	}
	return t.consumers.Start(ctx, func(ctx context.Context) {
		for {
			t.consume(ctx, s, q, group, h)
			s.ch.Close()
			for {
				if !broker.Sleep(ctx, time.Second) {
					return
				}
				if s, err = t.open(topic, q); err == nil {
					break
				}
				slog.Error("falha ao reconectar", "queue", q.main, "error", err)
			}
		}
	}, func() { s.ch.Close() })
}

func (t *Transport) consume(ctx context.Context, s session, q queues, group string, h eventbus.EnvelopeHandler) {
	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-s.deliveries:
			if !ok {
				return
			}
			if ctx.Err() != nil {
				return // fechar o canal devolve a mensagem
			}
			if err := t.deliver(ctx, d, q, group, h); err != nil {
				slog.Error("falha ao confirmar mensagem", "queue", q.main, "error", err)
				return
			}
		}
	}
}

func count(v any) int {
	switch n := v.(type) {
	case int32:
		return int(n)
	case int64:
		return int(n)
	}
	return 0
}

func (t *Transport) deliver(ctx context.Context, d amqp.Delivery, q queues,
	group string, h eventbus.EnvelopeHandler) error {
	// x-delivery-count cobre redevoluções do próprio broker (ex.: queda do consumidor)
	deliveries := count(d.Headers[deliveriesHeader]) + count(d.Headers["x-delivery-count"]) + 1
	e, err := t.policy.Handle(ctx, d.Body, deliveries, h)
	switch {
	case err == nil:
		return d.Ack(false)
	case ctx.Err() != nil:
		return d.Nack(false, true)
	}

	final := t.policy.Final(err, deliveries)
	target := q.retry
	headers := amqp.Table{deliveriesHeader: int64(deliveries)}
	if final {
		target = q.dead
		headers["x-eventbus-error"] = err.Error()
	}
	// confirma a cópia antes de dar ack no original
	msg := amqp.Publishing{MessageId: d.MessageId, Body: d.Body, Headers: headers}
	if perr := t.send(context.WithoutCancel(ctx), "", target, msg); perr != nil {
		return errors.Join(perr, d.Nack(false, true))
	}
	if final {
		t.policy.Dead(group, e, err)
	}
	return d.Ack(false)
}

// Close para os consumidores e fecha a conexão
func (t *Transport) Close() error {
	t.consumers.Close()

	t.connMu.Lock()
	defer t.connMu.Unlock()
	t.closed = true
	if t.conn == nil || t.conn.IsClosed() {
		return nil
	}
	return t.conn.Close()
}
