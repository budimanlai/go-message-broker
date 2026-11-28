package redis

import (
	"testing"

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
