package eventbus

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

// countingBroker counts successful publishes; it keeps accepting them after
// Disconnect so tests can tell "published" apart from "silently dropped".
type countingBroker struct {
	published     atomic.Int64
	disconnectErr error
	disconnects   atomic.Int32
}

func (c *countingBroker) Connect() error { return nil }
func (c *countingBroker) Disconnect() error {
	c.disconnects.Add(1)
	return c.disconnectErr
}
func (c *countingBroker) Subscribe(context.Context, string, broker.Handler) error { return nil }
func (c *countingBroker) Publish(context.Context, string, broker.Message) error {
	c.published.Add(1)
	return nil
}

func brokerOnlyBus(b broker.Broker, workers int) EventBus {
	return NewEventBus(Config{
		Broker:               b,
		BroadcastWorkerCount: workers,
		Default:              TopicConfig{EmitToBroker: true},
	})
}

// Emit after Close used to put the job on the (no longer drained) queue about
// half of the time, returning nil while the message was lost.
func TestClose_EmitAfterCloseIsPublished(t *testing.T) {
	b := &countingBroker{}
	eb := brokerOnlyBus(b, 2)
	if err := eb.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := eb.Close(); err != nil {
		t.Fatal(err)
	}
	const n = 200
	for i := 0; i < n; i++ {
		if err := eb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err != nil {
			t.Fatal(err)
		}
	}
	if got := b.published.Load(); got != n {
		t.Fatalf("published %d/%d after Close (rest silently lost)", got, n)
	}
}

// Every Emit that returned nil while Close was running must be published.
func TestClose_ConcurrentEmitNotLost(t *testing.T) {
	for round := 0; round < 20; round++ {
		b := &countingBroker{}
		eb := brokerOnlyBus(b, 2)
		if err := eb.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		var ok atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					if eb.Emit(context.Background(), "t", broker.NewMessage("t", nil)) == nil {
						ok.Add(1)
					}
				}
			}()
		}
		time.Sleep(time.Millisecond)
		_ = eb.Close()
		wg.Wait()
		if got, want := b.published.Load(), ok.Load(); got != want {
			t.Fatalf("round %d: published %d, Emit reported success %d times", round, got, want)
		}
	}
}

// Local handlers that forward to a broker topic (pipeline) keep working
// while Close drains the local bus.
func TestClose_LocalPipelineForwardedDuringClose(t *testing.T) {
	b := &countingBroker{}
	eb := NewEventBus(Config{
		Broker:               b,
		BroadcastWorkerCount: 2,
		WorkerPool:           1,
		BufferSize:           500,
		Topics: map[string]TopicConfig{
			"raw": {EmitToLocal: true, ConsumeFromLocal: true},
			"fwd": {EmitToBroker: true},
		},
	})
	if err := eb.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	eb.Subscribe("raw", func(ctx context.Context, m Message) error {
		return eb.Emit(ctx, "fwd", m)
	})
	const n = 300
	for i := 0; i < n; i++ {
		if err := eb.Emit(context.Background(), "raw", broker.NewMessage("raw", nil)); err != nil {
			t.Fatal(err)
		}
	}
	_ = eb.Close()
	if got := b.published.Load(); got != n {
		t.Fatalf("forwarded %d/%d", got, n)
	}
}

func TestClose_IdempotentAndReportsAllDisconnectErrors(t *testing.T) {
	a := &countingBroker{disconnectErr: errors.New("a down")}
	c := &countingBroker{disconnectErr: errors.New("c down")}
	eb := NewEventBus(Config{Brokers: map[string]broker.Adapter{"a": a, "c": c}})
	if err := eb.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	err := eb.Close()
	if err == nil || !strings.Contains(err.Error(), "a down") || !strings.Contains(err.Error(), "c down") {
		t.Fatalf("Close err = %v, want both disconnect errors", err)
	}
	if err2 := eb.Close(); err2 == nil || err2.Error() != err.Error() {
		t.Fatalf("second Close = %v, want same result", err2)
	}
	if a.disconnects.Load() != 1 || c.disconnects.Load() != 1 {
		t.Fatalf("Disconnect called %d/%d times, want once each", a.disconnects.Load(), c.disconnects.Load())
	}
}

func TestLocalBus_EmitAfterCloseReturnsError(t *testing.T) {
	lb := NewLocalBus(1, 10)
	lb.Subscribe("t", func(context.Context, Message) error { return nil })
	lb.Close()
	if err := lb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err == nil {
		t.Fatal("Emit after Close should return an error, not queue the message")
	}
}

func TestRetry_PanicCountsAsFailedAttempt(t *testing.T) {
	var calls int32
	h := applyRetry(func(context.Context, Message) error {
		if atomic.AddInt32(&calls, 1) == 1 {
			panic("boom")
		}
		return nil
	}, &RetryPolicy{MaxRetry: 2}, nil, "t", 0)
	if err := h(context.Background(), broker.NewMessage("t", nil)); err != nil {
		t.Fatalf("err = %v, want nil after retry", err)
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
}

type deadlineFallback struct{ remaining time.Duration }

func (d *deadlineFallback) Store(ctx context.Context, _ FailedPublish) error {
	dl, _ := ctx.Deadline()
	d.remaining = time.Until(dl)
	return nil
}

func TestRetry_FallbackStoreUsesPublishTimeout(t *testing.T) {
	fb := &deadlineFallback{}
	eb := NewEventBus(Config{
		PublishTimeout: 30 * time.Second,
		Fallback:       &FallbackConfig{Adapter: fb},
	}).(*eventBus)
	h := applyRetry(func(context.Context, Message) error { return errors.New("x") },
		&RetryPolicy{MaxRetry: 1}, eb.fallback, "t", eb.publishTimeout)
	if err := h(context.Background(), broker.NewMessage("t", nil)); err != nil {
		t.Fatal(err)
	}
	if fb.remaining < 20*time.Second {
		t.Fatalf("Store ctx deadline in %s, want ~30s (Config.PublishTimeout)", fb.remaining)
	}
}

// rejectingBroker behaves like a real non-shared adapter: Publish fails once
// Disconnect has been called.
type rejectingBroker struct {
	closed    atomic.Bool
	published atomic.Int64
}

func (r *rejectingBroker) Connect() error                                          { return nil }
func (r *rejectingBroker) Disconnect() error                                       { r.closed.Store(true); return nil }
func (r *rejectingBroker) Subscribe(context.Context, string, broker.Handler) error { return nil }
func (r *rejectingBroker) Publish(context.Context, string, broker.Message) error {
	if r.closed.Load() {
		return errors.New("channel/connection is not open")
	}
	r.published.Add(1)
	return nil
}

// Emit after Close on a real (disconnected) adapter must end up in the
// fallback, or be reported to the caller when there is none.
func TestClose_EmitAfterCloseOnDisconnectedBroker(t *testing.T) {
	fb := &mockFallbackAdapter{}
	b := &rejectingBroker{}
	eb := NewEventBus(Config{
		Broker: b, BroadcastWorkerCount: 2, Fallback: &FallbackConfig{Adapter: fb},
		Default: TopicConfig{EmitToBroker: true},
	})
	_ = eb.Start(context.Background())
	_ = eb.Close()
	if err := eb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err != nil {
		t.Fatalf("Emit with fallback: %v", err)
	}
	if fb.count() != 1 {
		t.Fatalf("fallback stored %d, want 1", fb.count())
	}

	noFb := brokerOnlyBus(&rejectingBroker{}, 2)
	_ = noFb.Start(context.Background())
	_ = noFb.Close()
	if err := noFb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err == nil {
		t.Fatal("Emit after Close without fallback should return an error")
	}
}

// blockingBroker blocks every Publish until release is closed.
type blockingBroker struct {
	countingBroker
	release chan struct{}
}

func (b *blockingBroker) Publish(ctx context.Context, topic string, msg broker.Message) error {
	select {
	case <-b.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return b.countingBroker.Publish(ctx, topic, msg)
}

// A full worker pool queue must not block Emit beyond the caller's ctx.
func TestEmit_FullQueueHonoursCallerCtx(t *testing.T) {
	b := &blockingBroker{release: make(chan struct{})}
	eb := NewEventBus(Config{
		Broker: b, BroadcastWorkerCount: 1, BroadcastQueueSize: 1, PublishTimeout: time.Minute,
		Default: TopicConfig{EmitToBroker: true},
	})
	_ = eb.Start(context.Background())
	defer func() { close(b.release); _ = eb.Close() }()

	// One job held by the worker, one filling the queue.
	for i := 0; i < 2; i++ {
		if err := eb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	startAt := time.Now()
	err := eb.Emit(ctx, "t", broker.NewMessage("t", nil))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if d := time.Since(startAt); d > 2*time.Second {
		t.Fatalf("Emit blocked %s despite caller ctx", d)
	}
}

// In synchronous mode the caller's deadline bounds the publish too.
func TestEmit_SyncHonoursCallerDeadline(t *testing.T) {
	b := &blockingBroker{release: make(chan struct{})}
	defer close(b.release)
	fb := &mockFallbackAdapter{}
	eb := NewEventBus(Config{
		Broker: b, PublishTimeout: time.Minute, Fallback: &FallbackConfig{Adapter: fb},
		Default: TopicConfig{EmitToBroker: true},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	startAt := time.Now()
	if err := eb.Emit(ctx, "t", broker.NewMessage("t", nil)); err != nil {
		t.Fatalf("Emit: %v (fallback should have stored it)", err)
	}
	if d := time.Since(startAt); d > 2*time.Second {
		t.Fatalf("Emit took %s, want ~100ms (caller deadline)", d)
	}
	if fb.count() != 1 {
		t.Fatalf("fallback stored %d, want 1", fb.count())
	}
}

type recordingMiddleware struct{ after error }

func (m *recordingMiddleware) BeforeHandle(context.Context, Message) error { return nil }
func (m *recordingMiddleware) AfterHandle(_ context.Context, _ Message, err error) {
	m.after = err
}

func TestMiddleware_PanicReachesAfterHandle(t *testing.T) {
	mw := &recordingMiddleware{}
	h := applyMiddleware(func(context.Context, Message) error { panic("boom") }, []Middleware{mw})
	err := h(context.Background(), broker.NewMessage("t", nil))
	if err == nil || mw.after == nil || !strings.Contains(mw.after.Error(), "handler panic") {
		t.Fatalf("err = %v, AfterHandle got %v; want handler panic error in both", err, mw.after)
	}
}
