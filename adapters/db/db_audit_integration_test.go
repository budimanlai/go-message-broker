//go:build integration

package db

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

// Duplicate registrations in the broker table (possible on schemas without
// a unique index) must not turn one Publish into several messages.
func TestIntegration_DuplicateRegistrationsNoDuplicateMessages(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		worker := shortWorker("dup")
		d := newConnected(t, tg, map[string]interface{}{"worker_name": worker})
		topic := uniq("it.dupreg")
		for i := 0; i < 2; i++ {
			if err := d.DB().Exec("INSERT INTO broker (worker_name, topic, status) VALUES (?, ?, 'active')", worker, topic).Error; err != nil {
				t.Fatal(err)
			}
		}
		if err := d.Publish(context.Background(), topic, broker.NewMessage(topic, []byte("x"))); err != nil {
			t.Fatal(err)
		}
		var n int64
		d.DB().Model(&BrokerMessage{}).Where("topic = ?", topic).Count(&n)
		if n != 1 {
			t.Fatalf("one Publish created %d messages for the same worker, want 1", n)
		}
	})
}

// Disconnect must stop polling even when the Subscribe ctx is never cancelled
// (shared instance: the connection stays open, so nothing else stops it).
func TestIntegration_DisconnectStopsPolling(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		pub := newConnected(t, tg, nil)
		worker := shortWorker("disc")
		sub, err := NewDBAdapter(map[string]interface{}{
			"db_instance": pub.DB(), "worker_name": worker, "poll_interval": 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = sub.Connect()
		topic := uniq("it.disc")
		var calls int32
		if err := sub.Subscribe(context.Background(), topic, func(context.Context, broker.Message) error {
			atomic.AddInt32(&calls, 1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := sub.Disconnect(); err != nil {
			t.Fatal(err)
		}
		_ = pub.Publish(context.Background(), topic, broker.NewMessage(topic, []byte("x")))
		time.Sleep(time.Second)
		if c := atomic.LoadInt32(&calls); c != 0 {
			t.Fatalf("handler called %d time(s) after Disconnect", c)
		}
		if err := sub.Subscribe(context.Background(), topic, func(context.Context, broker.Message) error { return nil }); err == nil {
			t.Fatal("Subscribe after Disconnect should fail")
		}
	})
}

// A panicking handler counts as a failed attempt instead of crashing the
// process and leaving the batch in "processing".
func TestIntegration_HandlerPanicCountsAsFailure(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		d := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("p"), "max_retry": 1})
		topic := uniq("it.panic")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_ = d.Subscribe(ctx, topic, func(context.Context, broker.Message) error { panic("bad payload") })
		_ = d.Publish(ctx, topic, broker.NewMessage(topic, []byte("x")))
		waitCount(t, d, "topic = ? AND status = 'failed' AND retry_count = 2", 1, topic)
	})
}
