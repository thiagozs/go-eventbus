// Package natsbus implementa eventbus.Transport sobre NATS JetStream.
//
// Cada grupo é um consumidor durável. A dead letter é um segundo stream,
// <Stream>_DLQ. Republicar o mesmo ID dentro da janela de deduplicação do
// stream (2 minutos) não gera nova entrega.
package natsbus

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/broker"
)

var _ eventbus.Transport = (*Transport)(nil)

// Config do transporte
type Config struct {
	URL    string // default: nats://127.0.0.1:4222
	Stream string // default: EVENTBUS
	Prefix string // prefixo dos subjects (default: events)
	// MaxAge descarta mensagens antigas, mesmo não consumidas (default: nunca)
	MaxAge   time.Duration
	Replicas int // default: 1
	Delivery eventbus.DeliveryPolicy
	Options  []nats.Option // credenciais, TLS etc.
}

// Transport sobre JetStream
type Transport struct {
	config    Config
	policy    broker.Policy
	conn      *nats.Conn
	js        jetstream.JetStream
	consumers broker.Consumers
}

// New conecta e cria os streams que ainda não existirem
func New(ctx context.Context, config Config) (*Transport, error) {
	if config.URL == "" {
		config.URL = nats.DefaultURL
	}
	if config.Stream == "" {
		config.Stream = "EVENTBUS"
	}
	if config.Prefix == "" {
		config.Prefix = "events"
	}
	conn, err := nats.Connect(config.URL, append([]nats.Option{nats.MaxReconnects(-1)}, config.Options...)...)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	streams := []jetstream.StreamConfig{
		{Name: config.Stream, Subjects: []string{config.Prefix + ".>"}, MaxAge: config.MaxAge, Replicas: config.Replicas},
		{Name: config.Stream + "_DLQ", Subjects: []string{config.Prefix + "_dlq.>"}, Replicas: config.Replicas},
	}
	for _, s := range streams {
		// um stream existente é mantido como está
		if _, err := js.CreateStream(ctx, s); err != nil && !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			conn.Close()
			return nil, fmt.Errorf("criar stream %s: %w", s.Name, err)
		}
	}
	return &Transport{config: config, policy: broker.NewPolicy(config.Delivery), conn: conn, js: js}, nil
}

// Publish retorna nil quando o stream confirmou a gravação
func (t *Transport) Publish(ctx context.Context, e eventbus.Envelope) error {
	if t.consumers.Closed() {
		return broker.ErrClosed
	}
	data, err := broker.Encode(e)
	if err != nil {
		return err
	}
	var opts []jetstream.PublishOpt
	if e.ID != "" {
		opts = append(opts, jetstream.WithMsgID(e.ID))
	}
	_, err = t.js.Publish(ctx, t.config.Prefix+"."+e.Type, data, opts...)
	return err
}

// consumerName gera um nome aceito pelo JetStream e sem colisões
func consumerName(group, topic string) string {
	sum := sha256.Sum256([]byte(group + "\x00" + topic))
	return fmt.Sprintf("%s_%x", strings.ReplaceAll(group+"_"+topic, ".", "_"), sum[:4])
}

// Subscribe inicia um consumidor do grupo
func (t *Transport) Subscribe(ctx context.Context, topic, group string,
	h eventbus.EnvelopeHandler) (io.Closer, error) {
	if err := broker.ValidSubscription(topic, group, h); err != nil {
		return nil, err
	}
	consumer, err := t.js.CreateOrUpdateConsumer(ctx, t.config.Stream, jetstream.ConsumerConfig{
		Durable:       consumerName(group, topic),
		FilterSubject: t.config.Prefix + "." + topic,
		DeliverPolicy: jetstream.DeliverNewPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       t.policy.AckTimeout + 5*time.Second,
		MaxDeliver:    -1,
	})
	if err != nil {
		return nil, fmt.Errorf("criar consumidor: %w", err)
	}
	return t.consumers.Start(ctx, func(ctx context.Context) {
		for ctx.Err() == nil {
			if err := t.consume(ctx, consumer, topic, group, h); err != nil && ctx.Err() == nil {
				slog.Error("consumo interrompido", "topic", topic, "group", group, "error", err)
				broker.Sleep(ctx, time.Second)
			}
		}
	}, func() {})
}

func (t *Transport) consume(ctx context.Context, consumer jetstream.Consumer,
	topic, group string, h eventbus.EnvelopeHandler) error {
	messages, err := consumer.Messages(jetstream.PullMaxMessages(1))
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, messages.Stop)
	defer stop()
	defer messages.Stop()

	for {
		msg, err := messages.Next()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return msg.Nak()
		}
		meta, err := msg.Metadata()
		if err != nil {
			return err
		}
		if err := t.deliver(ctx, msg, int(meta.NumDelivered), topic, group, h); err != nil {
			slog.Error("falha ao confirmar mensagem", "topic", topic, "group", group, "error", err)
		}
	}
}

func (t *Transport) deliver(ctx context.Context, msg jetstream.Msg, deliveries int,
	topic, group string, h eventbus.EnvelopeHandler) error {
	e, err := t.policy.Handle(ctx, msg.Data(), deliveries, h)
	switch {
	case err == nil:
		return msg.Ack()
	case ctx.Err() != nil:
		return msg.Nak()
	case !t.policy.Final(err, deliveries):
		return msg.NakWithDelay(t.policy.RedeliveryDelay)
	}
	dead := nats.NewMsg(t.config.Prefix + "_dlq." + consumerName(group, topic))
	dead.Data = msg.Data()
	dead.Header.Set("Eventbus-Group", group)
	dead.Header.Set("Eventbus-Error", strings.NewReplacer("\r", " ", "\n", " ").Replace(err.Error()))
	if _, perr := t.js.PublishMsg(context.WithoutCancel(ctx), dead); perr != nil {
		return errors.Join(perr, msg.NakWithDelay(t.policy.RedeliveryDelay))
	}
	t.policy.Dead(group, e, err)
	return msg.Ack()
}

// Close para os consumidores e fecha a conexão
func (t *Transport) Close() error {
	t.consumers.Close()
	t.conn.Close()
	return nil
}
