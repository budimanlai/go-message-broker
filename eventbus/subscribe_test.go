package eventbus

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

// subBroker records the topics it was asked to Subscribe to.
type subBroker struct {
	mockBroker
	mu     sync.Mutex
	topics []string
	done   chan struct{}
}

func newSubBroker() *subBroker { return &subBroker{done: make(chan struct{}, 10)} }

func (s *subBroker) Subscribe(_ context.Context, topic string, _ broker.Handler) error {
	s.mu.Lock()
	s.topics = append(s.topics, topic)
	s.mu.Unlock()
	s.done <- struct{}{}
	return nil
}

func (s *subBroker) waitSubscribed(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(time.Second):
		t.Fatal("expected Subscribe to be called")
	}
}

func (s *subBroker) subscribed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.topics)
}

func TestSubscribe_NamedBrokers(t *testing.T) {
	rabbit, redis, other := newSubBroker(), newSubBroker(), newSubBroker()
	eb := NewEventBus(Config{
		Brokers: map[string]broker.Adapter{"rabbit": rabbit, "redis": redis, "other": other},
		Topics: map[string]TopicConfig{
			"order.created": {ConsumeFromBroker: true, Brokers: []string{"rabbit", "redis"}},
		},
	})
	defer eb.Close()

	eb.Subscribe("order.created", func(context.Context, Message) error { return nil })

	rabbit.waitSubscribed(t)
	redis.waitSubscribed(t)
	time.Sleep(50 * time.Millisecond)
	if other.subscribed() != 0 {
		t.Error("broker not listed in TopicConfig.Brokers must not be subscribed")
	}
}

func TestSubscribe_DefaultBrokerWhenNoNamedBrokers(t *testing.T) {
	def, named := newSubBroker(), newSubBroker()
	eb := NewEventBus(Config{
		Broker:  def,
		Brokers: map[string]broker.Adapter{"named": named},
		Topics:  map[string]TopicConfig{"t": {ConsumeFromBroker: true}},
	})
	defer eb.Close()

	eb.Subscribe("t", func(context.Context, Message) error { return nil })

	def.waitSubscribed(t)
	time.Sleep(50 * time.Millisecond)
	if named.subscribed() != 0 {
		t.Error("named broker must not be subscribed when TopicConfig.Brokers is empty")
	}
}

func TestSubscribe_UnknownNamedBrokerDoesNotPanic(t *testing.T) {
	eb := NewEventBus(Config{
		Topics: map[string]TopicConfig{"t": {ConsumeFromBroker: true, Brokers: []string{"missing"}}},
	})
	defer eb.Close()
	eb.Subscribe("t", func(context.Context, Message) error { return nil })
}

func TestRetry_DelayStopsOnContextCancel(t *testing.T) {
	fb := &mockFallbackAdapter{}
	calls := 0
	h := applyRetry(func(context.Context, Message) error {
		calls++
		return errors.New("fail")
	}, &RetryPolicy{MaxRetry: 5, Delay: time.Hour}, &FallbackConfig{Adapter: fb}, "t", 0)

	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()

	start := time.Now()
	if err := h(ctx, Message{}); err != nil {
		t.Fatalf("expected nil after exhaustion, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("retry delay did not stop on context cancel")
	}
	if calls != 1 {
		t.Errorf("handler calls = %d, want 1", calls)
	}
	if fb.count() != 1 {
		t.Errorf("fallback Store calls = %d, want 1", fb.count())
	}
}

type failingFallback struct{}

func (failingFallback) Store(context.Context, FailedPublish) error { return errors.New("disk full") }

func TestEmit_FallbackStoreFails_ReturnsError(t *testing.T) {
	b := &mockBroker{publishErr: errors.New("down")}
	b.wg.Add(1)
	eb := NewEventBus(Config{
		Broker:   b,
		Fallback: &FallbackConfig{Adapter: failingFallback{}},
		Topics:   map[string]TopicConfig{"t": {EmitToBroker: true}},
	})
	if err := eb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err == nil {
		t.Error("Emit should return an error when both publish and fallback fail")
	}
}

func TestEmit_PublishOK_NoError(t *testing.T) {
	b := &mockBroker{}
	b.wg.Add(1)
	eb := NewEventBus(Config{Broker: b, Topics: map[string]TopicConfig{"t": {EmitToBroker: true}}})
	if err := eb.Emit(context.Background(), "t", broker.NewMessage("t", nil)); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestRetry_FallbackStoreFails_ReturnsError(t *testing.T) {
	h := applyRetry(func(context.Context, Message) error { return errors.New("fail") },
		&RetryPolicy{MaxRetry: 1}, &FallbackConfig{Adapter: failingFallback{}}, "t", 0)
	if err := h(context.Background(), Message{}); err == nil {
		t.Error("expected an error so the broker keeps the message")
	}
}

func TestPublishTimeout_DefaultAndCustom(t *testing.T) {
	if got := NewEventBus(Config{}).(*eventBus).publishTimeout; got != defaultPublishTimeout {
		t.Errorf("default publishTimeout = %v", got)
	}
	if got := NewEventBus(Config{PublishTimeout: time.Minute}).(*eventBus).publishTimeout; got != time.Minute {
		t.Errorf("publishTimeout = %v, want 1m", got)
	}
}
