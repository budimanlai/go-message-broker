//go:build integration

package redis

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	"github.com/go-redis/redis/v8"
)

// Disconnect must stop subscriptions even when their ctx is never cancelled.
func TestIntegration_DisconnectStopsSubscriber(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: redisAddr(t)})
	defer client.Close()
	r := newConnected(t, map[string]interface{}{"redis_client": client})
	topic := uniq("it.disc")

	var calls int32
	if err := r.Subscribe(context.Background(), topic, func(context.Context, broker.Message) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Disconnect(); err != nil {
		t.Fatal(err)
	}

	n, err := client.PubSubNumSub(context.Background(), topic).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n[topic] != 0 {
		t.Fatalf("%d subscriber(s) still active after Disconnect", n[topic])
	}
	_ = client.Publish(context.Background(), topic, "x").Err()
	time.Sleep(300 * time.Millisecond)
	if c := atomic.LoadInt32(&calls); c != 0 {
		t.Fatalf("handler called %d time(s) after Disconnect", c)
	}
	if err := r.Subscribe(context.Background(), topic, func(context.Context, broker.Message) error { return nil }); err == nil {
		t.Fatal("Subscribe after Disconnect should fail")
	}
}

// A panicking handler must not kill the process; later messages are handled.
func TestIntegration_HandlerPanicDoesNotStopSubscriber(t *testing.T) {
	r := newConnected(t, map[string]interface{}{"addr": redisAddr(t), "concurrency": 1})
	topic := uniq("it.panic")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := make(chan broker.Message, 1)
	if err := r.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error {
		if string(m.Payload) == "bad" {
			panic("bad payload")
		}
		got <- m
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = r.Publish(ctx, topic, broker.NewMessage(topic, []byte("bad")))
	_ = r.Publish(ctx, topic, broker.NewMessage(topic, []byte("good")))
	if m := recv(t, got); string(m.Payload) != "good" {
		t.Errorf("payload = %q", m.Payload)
	}
}
