//go:build integration

package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

// Run with (either or both):
//
//	GMB_MYSQL_DSN='root:pass@tcp(localhost:3306)/gmb?parseTime=true' \
//	GMB_PG_DSN='postgres://postgres:pass@localhost:5432/gmb?sslmode=disable' \
//	go test -tags integration ./adapters/db/
//
// The tests create the broker / broker_messages tables (as documented in
// docs/adapter-db.md) if they do not exist.

var ddl = map[string][]string{
	"mysql": {
		`CREATE TABLE IF NOT EXISTS broker (
			worker_name VARCHAR(255) NOT NULL, topic VARCHAR(255) NOT NULL,
			description TEXT, status VARCHAR(15) NOT NULL DEFAULT 'active',
			INDEX idx_broker_topic (topic))`,
		`CREATE TABLE IF NOT EXISTS broker_messages (
			id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
			worker_name VARCHAR(255) NOT NULL, topic VARCHAR(255) NOT NULL,
			payload TEXT, status VARCHAR(15) NOT NULL DEFAULT 'pending',
			retry_count INT NOT NULL DEFAULT 0, error_message TEXT,
			created_at DATETIME NOT NULL, processing_at DATETIME NULL,
			INDEX idx_bm_topic_worker_status (topic, worker_name, status))`,
	},
	"postgres": {
		`CREATE TABLE IF NOT EXISTS broker (
			worker_name VARCHAR(255) NOT NULL, topic VARCHAR(255) NOT NULL,
			description TEXT, status VARCHAR(15) NOT NULL DEFAULT 'active')`,
		`CREATE TABLE IF NOT EXISTS broker_messages (
			id BIGSERIAL PRIMARY KEY,
			worker_name VARCHAR(255) NOT NULL, topic VARCHAR(255) NOT NULL,
			payload TEXT, status VARCHAR(15) NOT NULL DEFAULT 'pending',
			retry_count INT NOT NULL DEFAULT 0, error_message TEXT,
			created_at TIMESTAMP NOT NULL, processing_at TIMESTAMP NULL)`,
	},
}

type target struct{ driver, dsn string }

func targets(t *testing.T) []target {
	t.Helper()
	var out []target
	if dsn := os.Getenv("GMB_MYSQL_DSN"); dsn != "" {
		out = append(out, target{"mysql", dsn})
	}
	if dsn := os.Getenv("GMB_PG_DSN"); dsn != "" {
		out = append(out, target{"postgres", dsn})
	}
	if len(out) == 0 {
		t.Skip("GMB_MYSQL_DSN / GMB_PG_DSN not set")
	}
	return out
}

func uniq(prefix string) string { return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()) }

// shortWorker returns a unique, short worker name (old schemas used VARCHAR(25)).
func shortWorker(prefix string) string {
	return fmt.Sprintf("%s%d", prefix, time.Now().UnixNano()%1e12)
}

func newConnected(t *testing.T, tg target, extra map[string]interface{}) *DBAdapter {
	t.Helper()
	cfg := map[string]interface{}{"driver": tg.driver, "dsn": tg.dsn, "poll_interval": 100 * time.Millisecond}
	for k, v := range extra {
		cfg[k] = v
	}
	b, err := NewDBAdapter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Disconnect() })
	d := b.(*DBAdapter)
	for _, stmt := range ddl[tg.driver] {
		if err := d.DB().Exec(stmt).Error; err != nil {
			t.Fatalf("ddl: %v", err)
		}
	}
	return d
}

func forEach(t *testing.T, fn func(t *testing.T, tg target)) {
	for _, tg := range targets(t) {
		tg := tg
		t.Run(tg.driver, func(t *testing.T) { fn(t, tg) })
	}
}

func TestIntegration_PublishSubscribe(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		d := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("w")})
		topic := uniq("it.roundtrip")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		got := make(chan broker.Message, 10)
		if err := d.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil }); err != nil {
			t.Fatal(err)
		}

		for i := 0; i < 3; i++ {
			if err := d.Publish(ctx, topic, broker.NewMessage(topic, []byte(fmt.Sprintf("m%d", i)))); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 3; i++ {
			select {
			case m := <-got:
				if m.Topic != topic {
					t.Errorf("topic = %q", m.Topic)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("received %d/3 messages", i)
			}
		}

		// All rows end as done.
		waitCount(t, d, "topic = ? AND status = 'done'", 3, topic)
	})
}

func TestIntegration_FanOut(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		topic := uniq("it.fanout")
		a := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("a")})
		b := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("b")})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var na, nb int32
		_ = a.Subscribe(ctx, topic, func(context.Context, broker.Message) error { atomic.AddInt32(&na, 1); return nil })
		_ = b.Subscribe(ctx, topic, func(context.Context, broker.Message) error { atomic.AddInt32(&nb, 1); return nil })

		if err := a.Publish(ctx, topic, broker.NewMessage(topic, []byte("x"))); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return atomic.LoadInt32(&na) == 1 && atomic.LoadInt32(&nb) == 1 })
	})
}

func TestIntegration_RetryStopsAtMaxRetry(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		d := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("r"), "max_retry": 2})
		topic := uniq("it.retry")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls int32
		_ = d.Subscribe(ctx, topic, func(context.Context, broker.Message) error {
			atomic.AddInt32(&calls, 1)
			return errors.New("boom")
		})
		_ = d.Publish(ctx, topic, broker.NewMessage(topic, []byte("x")))

		// 1 attempt + 2 retries, then failed.
		waitCount(t, d, "topic = ? AND retry_count = 3 AND status = 'failed'", 1, topic)
		time.Sleep(500 * time.Millisecond) // several more poll cycles
		if c := atomic.LoadInt32(&calls); c != 3 {
			t.Errorf("handler calls = %d, want 3 (1 + max_retry)", c)
		}
	})
}

func TestIntegration_MaxRetryZeroStillProcessesOnce(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		d := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("z"), "max_retry": 0})
		topic := uniq("it.retry0")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls int32
		_ = d.Subscribe(ctx, topic, func(context.Context, broker.Message) error {
			atomic.AddInt32(&calls, 1)
			return errors.New("boom")
		})
		_ = d.Publish(ctx, topic, broker.NewMessage(topic, []byte("x")))

		waitCount(t, d, "topic = ? AND status = 'failed'", 1, topic)
		if c := atomic.LoadInt32(&calls); c != 1 {
			t.Errorf("handler calls = %d, want 1", c)
		}
	})
}

// A message left in "processing" by a crashed worker is picked up again once
// processing_timeout has passed, and marked failed when retries run out.
func TestIntegration_RecoverStaleProcessing(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		worker := shortWorker("c")
		d := newConnected(t, tg, map[string]interface{}{
			"worker_name":        worker,
			"max_retry":          1,
			"processing_timeout": time.Second,
		})
		topic := uniq("it.stale")
		old := time.Now().UTC().Add(-time.Hour)
		payload := "crashed"
		insert := func(retry int) {
			row := BrokerMessage{WorkerName: worker, Topic: topic, Payload: &payload, Status: "processing",
				RetryCount: retry, CreatedAt: old, ProcessingAt: &old}
			if err := d.DB().Create(&row).Error; err != nil {
				t.Fatal(err)
			}
		}
		insert(0) // has a retry left -> reprocessed -> done
		insert(1) // no retries left -> failed

		// A message still within the timeout must not be touched (its
		// processing_at is in the future so it can never become stale here).
		fresh := time.Now().UTC().Add(time.Hour)
		busy := BrokerMessage{WorkerName: worker, Topic: topic, Payload: &payload, Status: "processing", CreatedAt: fresh, ProcessingAt: &fresh}
		if err := d.DB().Create(&busy).Error; err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls int32
		_ = d.Subscribe(ctx, topic, func(context.Context, broker.Message) error {
			atomic.AddInt32(&calls, 1)
			return nil
		})

		waitCount(t, d, "topic = ? AND status = 'done' AND retry_count = 1", 1, topic)
		waitCount(t, d, "topic = ? AND status = 'failed' AND error_message = 'processing timeout'", 1, topic)

		var b BrokerMessage
		d.DB().First(&b, busy.ID)
		if b.Status != "processing" || b.RetryCount != 0 {
			t.Errorf("in-progress message was recovered: status=%s retry=%d", b.Status, b.RetryCount)
		}
	})
}

// Two instances of the same service (same worker_name) must not process the
// same message twice.
func TestIntegration_SameWorkerNoDuplicateProcessing(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		worker := shortWorker("s")
		topic := uniq("it.nodup")
		a := newConnected(t, tg, map[string]interface{}{"worker_name": worker, "poll_interval": 10 * time.Millisecond})
		b := newConnected(t, tg, map[string]interface{}{"worker_name": worker, "poll_interval": 10 * time.Millisecond})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var mu sync.Mutex
		seen := map[string]int{}
		h := func(_ context.Context, m broker.Message) error {
			time.Sleep(20 * time.Millisecond)
			mu.Lock()
			seen[string(m.Payload)]++
			mu.Unlock()
			return nil
		}
		// Register the worker once, then let both instances poll.
		if err := a.Subscribe(ctx, topic, h); err != nil {
			t.Fatal(err)
		}
		if err := b.Subscribe(ctx, topic, h); err != nil {
			t.Fatal(err)
		}

		const n = 50
		for i := 0; i < n; i++ {
			_ = a.Publish(ctx, topic, broker.NewMessage(topic, []byte(fmt.Sprintf("m%d", i))))
		}
		waitCount(t, a, "topic = ? AND status = 'done'", n, topic)

		mu.Lock()
		defer mu.Unlock()
		for k, v := range seen {
			if v != 1 {
				t.Errorf("message %s processed %d times", k, v)
			}
		}
		if len(seen) != n {
			t.Errorf("processed %d distinct messages, want %d", len(seen), n)
		}
	})
}

func TestIntegration_SharedInstance(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		owner := newConnected(t, tg, map[string]interface{}{"worker_name": shortWorker("o")})
		b, err := NewDBAdapter(map[string]interface{}{"db_instance": owner.DB()})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Connect(); err != nil {
			t.Fatal(err)
		}
		if b.(*DBAdapter).DB() != owner.DB() {
			t.Fatal("DB() should return the shared instance")
		}
		if err := b.Disconnect(); err != nil {
			t.Fatal(err)
		}
		if err := owner.DB().Exec("SELECT 1").Error; err != nil {
			t.Errorf("Disconnect must not close a shared instance: %v", err)
		}
	})
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitCount(t *testing.T, d *DBAdapter, where string, want int64, args ...interface{}) {
	t.Helper()
	var n int64
	waitFor(t, func() bool {
		d.DB().Model(&BrokerMessage{}).Where(where, args...).Count(&n)
		return n == want
	})
}
