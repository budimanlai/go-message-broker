//go:build integration

package redis

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	"github.com/go-redis/redis/v8"
)

// Run with:
//
//	GMB_REDIS_ADDR=localhost:6379 go test -tags integration ./adapters/redis/
//
// Set GMB_REDIS_CONTAINER to a docker container name to also run the
// reconnect test (it restarts that container).

func redisAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("GMB_REDIS_ADDR")
	if addr == "" {
		t.Skip("GMB_REDIS_ADDR not set")
	}
	return addr
}

func uniq(prefix string) string { return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()) }

func recv(t *testing.T, ch <-chan broker.Message) broker.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for message")
		return broker.Message{}
	}
}

func newConnected(t *testing.T, cfg map[string]interface{}) *RedisAdapter {
	t.Helper()
	b, err := NewRedisAdapter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Disconnect() })
	return b.(*RedisAdapter)
}

func TestIntegration_PublishSubscribeAndClient(t *testing.T) {
	r := newConnected(t, map[string]interface{}{"addr": redisAddr(t)})
	topic := uniq("it.roundtrip")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Message, 1)
	if err := r.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("hello"))); err != nil {
		t.Fatal(err)
	}
	if m := recv(t, got); string(m.Payload) != "hello" || m.Topic != topic {
		t.Errorf("unexpected message: %+v", m)
	}

	// Client() must be a usable, connected client.
	key := uniq("it.key")
	if err := r.Client().Set(ctx, key, "v", time.Minute).Err(); err != nil {
		t.Fatalf("Client().Set: %v", err)
	}
	if v, _ := r.Client().Get(ctx, key).Result(); v != "v" {
		t.Errorf("Client().Get = %q", v)
	}
}

func TestIntegration_ContextCancelStopsSubscriber(t *testing.T) {
	r := newConnected(t, map[string]interface{}{"addr": redisAddr(t)})
	topic := uniq("it.cancel")

	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan broker.Message, 1)
	if err := r.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil }); err != nil {
		t.Fatal(err)
	}
	cancel()

	// Wait until the subscription is gone on the server side.
	deadline := time.Now().Add(5 * time.Second)
	for {
		n, err := r.Client().PubSubNumSub(context.Background(), topic).Result()
		if err != nil {
			t.Fatal(err)
		}
		if n[topic] == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("subscription still active after ctx cancel")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestIntegration_SharedClient(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: redisAddr(t)})
	defer client.Close()

	r := newConnected(t, map[string]interface{}{"redis_client": client})
	if r.Client() != client {
		t.Fatal("Client() should return the shared client")
	}
	if err := r.Disconnect(); err != nil {
		t.Fatal(err)
	}
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Errorf("Disconnect must not close a shared client: %v", err)
	}
}

func TestIntegration_ReconnectAfterBrokerRestart(t *testing.T) {
	addr := redisAddr(t)
	container := os.Getenv("GMB_REDIS_CONTAINER")
	if container == "" {
		t.Skip("GMB_REDIS_CONTAINER not set")
	}
	r := newConnected(t, map[string]interface{}{
		"addr":                  addr,
		"health_check_interval": time.Second,
	})
	topic := uniq("it.reconnect")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Message, 10)
	if err := r.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil }); err != nil {
		t.Fatal(err)
	}

	if out, err := exec.Command("docker", "restart", container).CombinedOutput(); err != nil {
		t.Fatalf("docker restart: %v %s", err, out)
	}

	// Pub/Sub is fire-and-forget: keep publishing until the resubscribed
	// subscriber receives one.
	deadline := time.After(30 * time.Second)
	for {
		select {
		case <-got:
			return
		case <-time.After(500 * time.Millisecond):
			_ = r.Publish(ctx, topic, broker.NewMessage(topic, []byte("after-restart")))
		case <-deadline:
			t.Fatal("subscriber did not resume after redis restart")
		}
	}
}

func runConcurrency(t *testing.T, concurrency, n int) (maxConcurrent int32, order []string) {
	t.Helper()
	r := newConnected(t, map[string]interface{}{"addr": redisAddr(t), "concurrency": concurrency})
	topic := uniq("it.concurrency")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cur, max int32
	var mu sync.Mutex
	done := make(chan struct{}, n)
	err := r.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error {
		c := atomic.AddInt32(&cur, 1)
		for {
			old := atomic.LoadInt32(&max)
			if c <= old || atomic.CompareAndSwapInt32(&max, old, c) {
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
		atomic.AddInt32(&cur, -1)
		mu.Lock()
		order = append(order, string(m.Payload))
		mu.Unlock()
		done <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte(fmt.Sprintf("%03d", i)))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatalf("processed %d/%d", i, n)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	return atomic.LoadInt32(&max), append([]string(nil), order...)
}

func TestIntegration_ParallelProcessing(t *testing.T) {
	if m, _ := runConcurrency(t, 5, 10); m != 5 {
		t.Errorf("max concurrent handlers = %d, want 5", m)
	}
}

func TestIntegration_SequentialProcessingKeepsOrder(t *testing.T) {
	m, order := runConcurrency(t, 1, 8)
	if m != 1 {
		t.Errorf("max concurrent handlers = %d, want 1", m)
	}
	for i, v := range order {
		if v != fmt.Sprintf("%03d", i) {
			t.Fatalf("order = %v, want ascending", order)
		}
	}
}
