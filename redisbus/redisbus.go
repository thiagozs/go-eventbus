// Package redisbus implementa eventbus.Transport sobre Redis Streams.
//
// Chaves, para o tópico T e o grupo G:
//
//	<prefix>:{T}            stream de eventos
//	<prefix>:{T}:delayed:G  sorted set com reentregas aguardando
//	<prefix>:{T}:retry:G    stream com reentregas prontas
//	<prefix>:{T}:dead       stream de dead letter
//
// A durabilidade depende da persistência configurada no Redis (AOF/RDB).
package redisbus

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/internal/broker"
)

var _ eventbus.Transport = (*Transport)(nil)

// Config do transporte
type Config struct {
	Addr     string // default: 127.0.0.1:6379
	Username string
	Password string
	DB       int
	TLS      *tls.Config // nil conecta sem TLS
	Prefix   string      // default: eventbus
	// MaxLen limita o stream de cada tópico (aproximado). Eventos cortados se
	// perdem mesmo sem terem sido consumidos. 0 não corta.
	MaxLen   int64
	Delivery eventbus.DeliveryPolicy
}

// Transport sobre Redis Streams
type Transport struct {
	config    Config
	policy    broker.Policy
	client    *redis.Client
	consumers broker.Consumers
}

// New conecta ao Redis
func New(ctx context.Context, config Config) (*Transport, error) {
	if config.Addr == "" {
		config.Addr = "127.0.0.1:6379"
	}
	if config.Prefix == "" {
		config.Prefix = "eventbus"
	}
	client := redis.NewClient(&redis.Options{
		Addr: config.Addr, Username: config.Username, Password: config.Password, DB: config.DB,
		TLSConfig: config.TLS,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, err
	}
	return &Transport{config: config, policy: broker.NewPolicy(config.Delivery), client: client}, nil
}

// as chaves de um tópico usam a mesma hash tag, para funcionar em cluster
func (t *Transport) key(topic string, parts ...string) string {
	return strings.Join(append([]string{t.config.Prefix, "{" + topic + "}"}, parts...), ":")
}

// Publish retorna nil quando o Redis gravou o evento
func (t *Transport) Publish(ctx context.Context, e eventbus.Envelope) error {
	if t.consumers.Closed() {
		return broker.ErrClosed
	}
	data, err := broker.Encode(e)
	if err != nil {
		return err
	}
	return t.client.XAdd(ctx, &redis.XAddArgs{
		Stream: t.key(e.Type), MaxLen: t.config.MaxLen, Approx: true,
		Values: map[string]any{"data": data},
	}).Err()
}

type consumer struct {
	name, topic, group     string
	stream, retry, delayed string
	handler                eventbus.EnvelopeHandler
}

// Subscribe inicia um consumidor do grupo
func (t *Transport) Subscribe(ctx context.Context, topic, group string,
	h eventbus.EnvelopeHandler) (io.Closer, error) {
	if err := broker.ValidSubscription(topic, group, h); err != nil {
		return nil, err
	}
	c := consumer{
		name: uuid.NewV7().String(), topic: topic, group: group, handler: h,
		stream: t.key(topic), retry: t.key(topic, "retry", group), delayed: t.key(topic, "delayed", group),
	}
	// grupo novo começa no fim do stream; um existente continua de onde parou
	for stream, start := range map[string]string{c.stream: "$", c.retry: "0"} {
		err := t.client.XGroupCreateMkStream(ctx, stream, group, start).Err()
		if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
			return nil, fmt.Errorf("criar grupo %s: %w", group, err)
		}
	}
	return t.consumers.Start(ctx, func(ctx context.Context) {
		for ctx.Err() == nil {
			if err := t.poll(ctx, c); err != nil && ctx.Err() == nil {
				slog.Error("consumo interrompido", "topic", topic, "group", group, "error", err)
				broker.Sleep(ctx, time.Second)
			}
		}
	}, func() { t.forget(c) })
}

// forget remove o consumidor se ele não deixou mensagens pendentes
func (t *Transport) forget(c consumer) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, stream := range []string{c.stream, c.retry} {
		pending, err := t.client.XPendingExt(ctx, &redis.XPendingExtArgs{
			Stream: stream, Group: c.group, Consumer: c.name, Start: "-", End: "+", Count: 1,
		}).Result()
		if err == nil && len(pending) == 0 {
			t.client.XGroupDelConsumer(ctx, stream, c.group, c.name)
		}
	}
}

// move atomicamente as reentregas vencidas para o stream de retry do grupo
var promote = redis.NewScript(`
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 10)
for _, member in ipairs(due) do
	local m = cjson.decode(member)
	redis.call('XADD', KEYS[2], '*', 'data', m.data, 'n', m.n)
	redis.call('ZREM', KEYS[1], member)
end
return #due
`)

type delayed struct {
	ID   string `json:"id"` // torna o membro único
	Data string `json:"data"`
	N    int    `json:"n"`
}

func (t *Transport) poll(ctx context.Context, c consumer) error {
	// comandos não são cancelados no meio, para não perder a resposta
	cmd := context.WithoutCancel(ctx)

	err := promote.Run(cmd, t.client, []string{c.delayed, c.retry}, time.Now().UnixMilli()).Err()
	if err != nil {
		return err
	}

	// retoma o que ficou pendente de consumidores que caíram
	for _, stream := range []string{c.stream, c.retry} {
		msgs, _, err := t.client.XAutoClaim(cmd, &redis.XAutoClaimArgs{
			Stream: stream, Group: c.group, Consumer: c.name,
			MinIdle: t.policy.AckTimeout + 5*time.Second, Start: "0", Count: 1,
		}).Result()
		if err != nil {
			return err
		}
		for _, msg := range msgs {
			pending, err := t.client.XPendingExt(cmd, &redis.XPendingExtArgs{
				Stream: stream, Group: c.group, Start: msg.ID, End: msg.ID, Count: 1,
			}).Result()
			if err != nil {
				return err
			}
			times := 1
			if len(pending) == 1 {
				times = int(pending[0].RetryCount)
			}
			if err := t.deliver(ctx, c, stream, msg, times); err != nil {
				return err
			}
		}
	}

	block := min(t.policy.RedeliveryDelay, 200*time.Millisecond)
	streams, err := t.client.XReadGroup(cmd, &redis.XReadGroupArgs{
		Group: c.group, Consumer: c.name, Streams: []string{c.stream, c.retry, ">", ">"},
		Count: 1, Block: max(block, time.Millisecond),
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, s := range streams {
		for _, msg := range s.Messages {
			if err := t.deliver(ctx, c, s.Stream, msg, 1); err != nil {
				return err
			}
		}
	}
	return nil
}

// deliver processa uma mensagem; times é quantas vezes o Redis já a entregou
func (t *Transport) deliver(ctx context.Context, c consumer, stream string, msg redis.XMessage, times int) error {
	cmd := context.WithoutCancel(ctx)
	data, _ := msg.Values["data"].(string)
	previous := 0
	if n, ok := msg.Values["n"].(string); ok {
		previous, _ = strconv.Atoi(n)
	}
	deliveries := previous + times

	var e eventbus.Envelope
	err := ctx.Err()
	if err == nil {
		e, err = t.policy.Handle(ctx, []byte(data), deliveries, c.handler)
	}

	// a próxima etapa e o ack são gravados na mesma transação
	pipe := t.client.TxPipeline()
	final := false
	if err != nil {
		interrupted := ctx.Err() != nil
		final = !interrupted && t.policy.Final(err, deliveries)
		if final {
			pipe.XAdd(cmd, &redis.XAddArgs{Stream: t.key(c.topic, "dead"), Values: map[string]any{
				"data": data, "group": c.group, "error": err.Error(),
			}})
		} else {
			due := time.Now().Add(t.policy.RedeliveryDelay)
			if interrupted {
				deliveries, due = deliveries-1, time.Now()
			}
			member, merr := json.Marshal(delayed{ID: uuid.NewV7().String(), Data: data, N: deliveries})
			if merr != nil {
				return merr
			}
			pipe.ZAdd(cmd, c.delayed, redis.Z{Score: float64(due.UnixMilli()), Member: member})
		}
	}
	pipe.XAck(cmd, stream, c.group, msg.ID)
	if stream == c.retry {
		pipe.XDel(cmd, stream, msg.ID)
	}
	if _, perr := pipe.Exec(cmd); perr != nil {
		return perr
	}
	if final {
		t.policy.Dead(c.group, e, err)
	}
	return nil
}

// Close para os consumidores e fecha a conexão
func (t *Transport) Close() error {
	t.consumers.Close()
	return t.client.Close()
}
