//go:build integration

package eventbus_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	rabbitadapter "github.com/budimanlai/go-message-broker/adapters/rabbitmq"
	redisadapter "github.com/budimanlai/go-message-broker/adapters/redis"
	"github.com/budimanlai/go-message-broker/eventbus"
)

// Run with GMB_RABBIT_URL and GMB_REDIS_ADDR set:
//
//	go test -tags integration ./eventbus/

func TestIntegration_EventBusMultiBroker(t *testing.T) {
	rabbitURL, redisAddr := os.Getenv("GMB_RABBIT_URL"), os.Getenv("GMB_REDIS_ADDR")
	if rabbitURL == "" || redisAddr == "" {
		t.Skip("GMB_RABBIT_URL / GMB_REDIS_ADDR not set")
	}

	rabbit, err := broker.New("rabbitmq", map[string]interface{}{
		"url":         rabbitURL,
		"worker_name": fmt.Sprintf("eb-%d", time.Now().UnixNano()),
	})
	if err != nil {
		t.Fatal(err)
	}
	redis, err := broker.New("redis", map[string]interface{}{"addr": redisAddr})
	if err != nil {
		t.Fatal(err)
	}

	topic := fmt.Sprintf("it.eb.%d", time.Now().UnixNano())
	eb := eventbus.NewEventBus(eventbus.Config{
		Brokers:              map[string]broker.Adapter{"rabbit": rabbit, "redis": redis},
		BroadcastWorkerCount: 2,
		Topics: map[string]eventbus.TopicConfig{
			topic: {
				EmitToBroker:      true,
				ConsumeFromBroker: true,
				Brokers:           []string{"rabbit", "redis"},
			},
		},
	})
	ctx := context.Background()
	if err := eb.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eb.Close()

	// Getters return the configured adapters, and the raw connections work.
	if b, ok := eb.GetBroker("redis"); !ok || b.(*redisadapter.RedisAdapter).Client().Ping(ctx).Err() != nil {
		t.Fatal("GetBroker(redis) should return a connected Redis adapter")
	}
	if b, ok := eb.GetBroker("rabbit"); !ok || b.(*rabbitadapter.RabbitMQAdapter).Connection().IsClosed() {
		t.Fatal("GetBroker(rabbit) should return a connected RabbitMQ adapter")
	}

	got := make(chan broker.Message, 4)
	eb.Subscribe(topic, func(_ context.Context, m broker.Message) error {
		got <- m
		return nil
	})
	time.Sleep(time.Second) // let both consumers attach

	if err := eb.Emit(ctx, topic, broker.NewMessage(topic, []byte("both"))); err != nil {
		t.Fatal(err)
	}

	// One copy from RabbitMQ and one from Redis.
	for i := 0; i < 2; i++ {
		select {
		case m := <-got:
			if string(m.Payload) != "both" {
				t.Errorf("payload = %q", m.Payload)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("received %d/2 copies (one per named broker)", i)
		}
	}
}
