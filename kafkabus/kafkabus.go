// Package kafkabus implementa eventbus.Transport sobre Kafka.
//
// Cada par grupo+tópico é um consumer group <group>.<topic>, e a dead letter é
// o tópico <prefix><topic>.dead. Diferenças em relação aos outros transportes:
//
//   - a reentrega acontece no próprio consumidor e segura a partição, o que
//     preserva a ordem; a contagem recomeça se o processo reiniciar;
//   - o paralelismo de um grupo é limitado pelo número de partições.
package kafkabus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/broker"
)

var _ eventbus.Transport = (*Transport)(nil)

// Config do transporte
type Config struct {
	Brokers           []string // default: 127.0.0.1:9092
	Prefix            string   // prefixo dos tópicos
	Partitions        int32    // em tópicos criados aqui (default: 6)
	ReplicationFactor int16    // em tópicos criados aqui (default: o do broker)
	Delivery          eventbus.DeliveryPolicy
	Options           []kgo.Opt // SASL, TLS etc., para produtor e consumidores
}

// Transport sobre Kafka
type Transport struct {
	config    Config
	policy    broker.Policy
	producer  *kgo.Client
	admin     *kadm.Client
	consumers broker.Consumers

	mu     sync.Mutex // serializa a criação de tópicos e grupos
	topics map[string]bool
}

// New conecta ao cluster
func New(ctx context.Context, config Config) (*Transport, error) {
	if len(config.Brokers) == 0 {
		config.Brokers = []string{"127.0.0.1:9092"}
	}
	if config.Partitions <= 0 {
		config.Partitions = 6
	}
	if config.ReplicationFactor <= 0 {
		config.ReplicationFactor = -1
	}
	producer, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(config.Brokers...)}, config.Options...)...)
	if err != nil {
		return nil, err
	}
	if err := producer.Ping(ctx); err != nil {
		producer.Close()
		return nil, err
	}
	return &Transport{
		config: config, policy: broker.NewPolicy(config.Delivery),
		producer: producer, admin: kadm.NewClient(producer), topics: map[string]bool{},
	}, nil
}

func (t *Transport) ensureTopic(ctx context.Context, topic string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.topics[topic] {
		return nil
	}
	_, err := t.admin.CreateTopic(ctx, t.config.Partitions, t.config.ReplicationFactor, nil, topic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("criar tópico %s: %w", topic, err)
	}
	t.topics[topic] = true
	return nil
}

func (t *Transport) produce(ctx context.Context, r *kgo.Record) error {
	if err := t.ensureTopic(ctx, r.Topic); err != nil {
		return err
	}
	return t.producer.ProduceSync(ctx, r).FirstErr()
}

// Publish retorna nil quando as réplicas confirmaram o evento
func (t *Transport) Publish(ctx context.Context, e eventbus.Envelope) error {
	if t.consumers.Closed() {
		return broker.ErrClosed
	}
	data, err := broker.Encode(e)
	if err != nil {
		return err
	}
	return t.produce(ctx, &kgo.Record{Topic: t.config.Prefix + e.Type, Key: []byte(e.ID), Value: data})
}

// startAtEnd grava o fim atual como posição inicial das partições em que o
// grupo ainda não tem offset. Assim um grupo novo não relê o histórico, e um
// existente não perde o que chegou enquanto estava parado.
func (t *Transport) startAtEnd(ctx context.Context, group, topic string) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	committed, err := t.admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return err
	}
	ends, err := t.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err := ends.Error(); err != nil {
		return err
	}
	var missing kadm.Offsets
	ends.Each(func(o kadm.ListedOffset) {
		if c, ok := committed.Lookup(o.Topic, o.Partition); !ok || c.At < 0 {
			missing.AddOffset(o.Topic, o.Partition, o.Offset, -1)
		}
	})
	if len(missing) == 0 {
		return nil
	}
	err = t.admin.CommitAllOffsets(ctx, group, missing)
	// o grupo já tem membros ativos, que cuidam da própria posição
	if errors.Is(err, kerr.UnknownMemberID) || errors.Is(err, kerr.IllegalGeneration) ||
		errors.Is(err, kerr.RebalanceInProgress) {
		return nil
	}
	return err
}

// Subscribe inicia um consumidor do grupo
func (t *Transport) Subscribe(ctx context.Context, topic, group string,
	h eventbus.EnvelopeHandler) (io.Closer, error) {
	if err := broker.ValidSubscription(topic, group, h); err != nil {
		return nil, err
	}
	name := t.config.Prefix + topic
	id := group + "." + name
	if err := t.ensureTopic(ctx, name); err != nil {
		return nil, err
	}
	if err := t.startAtEnd(ctx, id, name); err != nil {
		return nil, fmt.Errorf("posicionar grupo %s: %w", id, err)
	}
	client, err := kgo.NewClient(append(slices.Clone(t.config.Options),
		kgo.SeedBrokers(t.config.Brokers...),
		kgo.ConsumerGroup(id),
		kgo.ConsumeTopics(name),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // partições novas
		kgo.DisableAutoCommit(),
	)...)
	if err != nil {
		return nil, err
	}
	return t.consumers.Start(ctx, func(ctx context.Context) {
		for ctx.Err() == nil {
			fetches := client.PollRecords(ctx, 1)
			if ctx.Err() != nil {
				return
			}
			fetches.EachError(func(_ string, _ int32, err error) {
				slog.Error("consumo interrompido", "topic", name, "group", group, "error", err)
			})
			if fetches.Err() != nil {
				broker.Sleep(ctx, time.Second)
			}
			for _, r := range fetches.Records() {
				if !t.process(ctx, r, name, group, h) {
					return // sem commit: o evento será entregue de novo
				}
				if err := client.CommitRecords(context.WithoutCancel(ctx), r); err != nil {
					slog.Error("falha no commit", "topic", name, "group", group, "error", err)
				}
			}
		}
	}, client.Close)
}

// process tenta até o sucesso ou a dead letter. Retorna false se interrompido.
func (t *Transport) process(ctx context.Context, r *kgo.Record, topic, group string,
	h eventbus.EnvelopeHandler) bool {
	for deliveries := 1; ; deliveries++ {
		e, err := t.policy.Handle(ctx, r.Value, deliveries, h)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if !t.policy.Final(err, deliveries) {
			if !broker.Sleep(ctx, t.policy.RedeliveryDelay) {
				return false
			}
			continue
		}
		dead := &kgo.Record{Topic: topic + ".dead", Key: r.Key, Value: r.Value, Headers: []kgo.RecordHeader{
			{Key: "eventbus-group", Value: []byte(group)},
			{Key: "eventbus-error", Value: []byte(err.Error())},
		}}
		// sem a dead letter gravada não há commit
		for {
			perr := t.produce(context.WithoutCancel(ctx), dead)
			if perr == nil {
				break
			}
			slog.Error("falha ao gravar dead letter", "topic", dead.Topic, "error", perr)
			if !broker.Sleep(ctx, t.policy.RedeliveryDelay) {
				return false
			}
		}
		t.policy.Dead(group, e, err)
		return true
	}
}

// Close para os consumidores e fecha a conexão
func (t *Transport) Close() error {
	t.consumers.Close()
	t.producer.Close()
	return nil
}
