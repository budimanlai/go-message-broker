//go:build integration

package db

import (
	"context"
	"net/url"
	"strings"
	"sync"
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

const uniqueDB = "gmb_unique"

// uniqueDDL is the recommended schema from docs/adapter-db.md, including the
// unique index on broker (worker_name, topic).
var uniqueDDL = map[string][]string{
	"mysql": {
		`CREATE TABLE IF NOT EXISTS broker (
			worker_name VARCHAR(255) NOT NULL, topic VARCHAR(255) NOT NULL,
			description TEXT, status VARCHAR(15) NOT NULL DEFAULT 'active',
			INDEX idx_broker_topic (topic),
			UNIQUE KEY idx_broker_worker_topic (worker_name, topic))`,
		ddl["mysql"][1],
	},
	"postgres": {
		`CREATE TABLE IF NOT EXISTS broker (
			worker_name VARCHAR(255) NOT NULL, topic VARCHAR(255) NOT NULL,
			description TEXT, status VARCHAR(15) NOT NULL DEFAULT 'active')`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_broker_worker_topic ON broker (worker_name, topic)`,
		ddl["postgres"][1],
	},
}

// withDatabase returns dsn pointing at database name instead.
func withDatabase(t *testing.T, driver, dsn, name string) string {
	t.Helper()
	if driver == "postgres" {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + name
		return u.String()
	}
	// MySQL: user:pass@tcp(host:port)/dbname?params
	base, params, _ := strings.Cut(dsn, "?")
	i := strings.LastIndex(base, "/")
	if i < 0 {
		t.Skipf("cannot derive a second database from MySQL DSN")
	}
	out := base[:i+1] + name
	if params != "" {
		out += "?" + params
	}
	return out
}

// uniqueTarget creates (once) a separate database with the recommended
// schema, so the main test database can keep a schema without the unique
// index for the duplicate-registration test.
func uniqueTarget(t *testing.T, tg target) target {
	t.Helper()
	admin := newConnected(t, tg, nil)
	switch tg.driver {
	case "mysql":
		if err := admin.DB().Exec("CREATE DATABASE IF NOT EXISTS " + uniqueDB).Error; err != nil {
			t.Fatal(err)
		}
	case "postgres":
		var n int64
		admin.DB().Raw("SELECT count(*) FROM pg_database WHERE datname = ?", uniqueDB).Scan(&n)
		if n == 0 {
			if err := admin.DB().Exec("CREATE DATABASE " + uniqueDB).Error; err != nil && !strings.Contains(err.Error(), "already exists") {
				t.Fatal(err)
			}
		}
	}
	ut := target{tg.driver, withDatabase(t, tg.driver, tg.dsn, uniqueDB)}
	b, err := NewDBAdapter(map[string]interface{}{"driver": ut.driver, "dsn": ut.dsn})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Connect(); err != nil {
		t.Fatal(err)
	}
	defer b.Disconnect()
	for _, stmt := range uniqueDDL[tg.driver] {
		if err := b.(*DBAdapter).DB().Exec(stmt).Error; err != nil {
			t.Fatalf("ddl: %v", err)
		}
	}
	return ut
}

// Several instances with the same worker_name subscribing at the same time
// on the recommended schema (unique index): the losers of the
// FirstOrCreate race hit the unique index and must still succeed.
func TestIntegration_ConcurrentSubscribeWithUniqueIndex(t *testing.T) {
	forEach(t, func(t *testing.T, tg target) {
		ut := uniqueTarget(t, tg)
		worker := shortWorker("uq")
		topic := uniq("it.unique")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		const n = 8
		adapters := make([]*DBAdapter, n)
		for i := range adapters {
			b, err := NewDBAdapter(map[string]interface{}{"driver": ut.driver, "dsn": ut.dsn, "worker_name": worker})
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Connect(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Disconnect() })
			adapters[i] = b.(*DBAdapter)
		}

		start := make(chan struct{})
		errs := make(chan error, n)
		var wg sync.WaitGroup
		for _, a := range adapters {
			wg.Add(1)
			go func(a *DBAdapter) {
				defer wg.Done()
				<-start
				errs <- a.Subscribe(ctx, topic, func(context.Context, broker.Message) error { return nil })
			}(a)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Subscribe failed: %v", err)
			}
		}

		var rows int64
		adapters[0].DB().Model(&Broker{}).Where("worker_name = ? AND topic = ?", worker, topic).Count(&rows)
		if rows != 1 {
			t.Fatalf("broker rows = %d, want 1", rows)
		}
	})
}
