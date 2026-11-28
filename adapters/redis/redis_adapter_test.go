package redis

import (
	"context"
	"testing"

	broker "github.com/budimanlai/go-message-broker"

	"github.com/go-redis/redis/v8"
)

func TestClient_SharedReturnsSameClient(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	defer client.Close()

	b, err := NewRedisAdapter(map[string]interface{}{"redis_client": client})
	if err != nil {
		t.Fatal(err)
	}
	if got := b.(*RedisAdapter).Client(); got != client {
		t.Errorf("Client() = %p, want shared %p", got, client)
	}
}

func TestClient_NonSharedBeforeConnectIsNil(t *testing.T) {
	b, err := NewRedisAdapter(map[string]interface{}{"addr": "localhost:6379"})
	if err != nil {
		t.Fatal(err)
	}
	if b.(*RedisAdapter).Client() != nil {
		t.Error("Client() before Connect should be nil")
	}
}

func TestPublishSubscribe_BeforeConnectReturnsError(t *testing.T) {
	b, _ := NewRedisAdapter(map[string]interface{}{"addr": "localhost:6379"})
	if err := b.Publish(context.Background(), "t", broker.Message{}); err == nil {
		t.Error("Publish before Connect should return an error, not panic")
	}
	if err := b.Subscribe(context.Background(), "t", nil); err == nil {
		t.Error("Subscribe before Connect should return an error, not panic")
	}
}

func TestConcurrencyConfig(t *testing.T) {
	b, _ := NewRedisAdapter(map[string]interface{}{"addr": "x"})
	if got := b.(*RedisAdapter).concurrency; got != defaultConcurrency {
		t.Errorf("default concurrency = %d, want %d", got, defaultConcurrency)
	}
	b, _ = NewRedisAdapter(map[string]interface{}{"addr": "x", "concurrency": 1})
	if got := b.(*RedisAdapter).concurrency; got != 1 {
		t.Errorf("concurrency = %d, want 1", got)
	}
}
