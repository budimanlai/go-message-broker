package eventbus

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

const defaultPublishTimeout = 5 * time.Second

type Handler = broker.Handler
type Message = broker.Message

type TopicConfig struct {
	EmitToLocal  bool
	EmitToBroker bool

	ConsumeFromLocal  bool
	ConsumeFromBroker bool

	// Brokers lists named broker keys (from Config.Brokers) this topic targets.
	// Empty means existing behavior applies (uses Config.Broker).
	Brokers []string

	// Middleware is applied in order to every handler subscribed to this topic.
	// Empty means no middleware (existing behavior).
	Middleware []Middleware

	// Retry configures how many times the handler is retried on failure.
	// Nil means no retry (existing behavior).
	Retry *RetryPolicy
}

type EventBus interface {
	Start(ctx context.Context) error
	Emit(ctx context.Context, topic string, msg Message) error
	Subscribe(topic string, handler Handler)
	Close() error

	// Broker returns the default broker set via Config.Broker (nil if unset).
	Broker() broker.Broker

	// GetBroker returns the named adapter registered in Config.Brokers.
	// The second return value is false if no adapter has that name.
	GetBroker(name string) (broker.Adapter, bool)
}

type eventBus struct {
	local        *LocalBus
	broker       broker.Broker
	brokers      map[string]broker.Adapter
	fallback     *FallbackConfig
	topicConfigs map[string]TopicConfig
	defaultCfg   TopicConfig

	broadcastQueue       chan broadcastJob
	broadcastWorkerCount int
	broadcastWg          sync.WaitGroup
	publishTimeout       time.Duration

	// queueMu/queueClosed make enqueueing and Close mutually exclusive: once
	// Close has set queueClosed nothing is put on broadcastQueue any more,
	// and anything enqueued before that is drained by Close.
	queueMu     sync.RWMutex
	queueClosed bool

	closeOnce sync.Once
	closeErr  error

	ctx    context.Context
	cancel context.CancelFunc

	started bool
	mu      sync.Mutex
}

type Config struct {
	// Broker is the single default broker (backward compatible).
	Broker broker.Broker

	// Brokers is a named set of adapters for multi-broker routing.
	// Keys are arbitrary names referenced from TopicConfig.Brokers.
	Brokers map[string]broker.Adapter

	// Fallback configures what happens when a broker publish fails.
	// Nil means publish errors are silently dropped (async publish cannot surface them).
	Fallback *FallbackConfig

	// BroadcastWorkerCount is the number of broker publish workers.
	// 0 (default) uses synchronous mode: publish runs in the Emit goroutine.
	// Any positive value enables the worker pool: Emit enqueues jobs and workers publish.
	BroadcastWorkerCount int

	// BroadcastQueueSize is the capacity of the broadcast job queue.
	// Only used when BroadcastWorkerCount > 0. Defaults to 100 when unset.
	BroadcastQueueSize int

	// PublishTimeout bounds a single broker publish, including the time an
	// adapter spends waiting for a reconnect. Defaults to 5s when unset.
	PublishTimeout time.Duration

	Topics     map[string]TopicConfig
	Default    TopicConfig
	WorkerPool int
	BufferSize int
}

// resolvedBroker pairs a broker name with its adapter so the name can be
// included in FailedPublish when a publish error occurs.
type resolvedBroker struct {
	name    string
	adapter broker.Adapter
}

func NewEventBus(cfg Config) EventBus {
	var local *LocalBus

	if cfg.WorkerPool > 0 {
		local = NewLocalBus(cfg.WorkerPool, cfg.BufferSize)
	}

	var broadcastQueue chan broadcastJob
	if cfg.BroadcastWorkerCount > 0 {
		queueSize := cfg.BroadcastQueueSize
		if queueSize <= 0 {
			queueSize = 100
		}
		broadcastQueue = make(chan broadcastJob, queueSize)
	}

	defaultCfg := cfg.Default
	if !defaultCfg.EmitToLocal && !defaultCfg.EmitToBroker {
		defaultCfg.EmitToLocal = true
		defaultCfg.ConsumeFromLocal = true
	}

	publishTimeout := cfg.PublishTimeout
	if publishTimeout <= 0 {
		publishTimeout = defaultPublishTimeout
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &eventBus{
		publishTimeout:       publishTimeout,
		local:                local,
		broker:               cfg.Broker,
		brokers:              cfg.Brokers,
		fallback:             cfg.Fallback,
		broadcastQueue:       broadcastQueue,
		broadcastWorkerCount: cfg.BroadcastWorkerCount,
		topicConfigs:         cfg.Topics,
		defaultCfg:           defaultCfg,
		ctx:                  ctx,
		cancel:               cancel,
	}
}

func (e *eventBus) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.started {
		return nil
	}

	connected := map[broker.Adapter]bool{}

	if e.broker != nil {
		if err := e.broker.Connect(); err != nil {
			return err
		}
		connected[e.broker] = true
	}

	for name, b := range e.brokers {
		if connected[b] {
			continue
		}
		if err := b.Connect(); err != nil {
			return fmt.Errorf("eventbus: connect broker %q: %w", name, err)
		}
		connected[b] = true
	}

	e.broadcastWg.Add(e.broadcastWorkerCount)
	for i := 0; i < e.broadcastWorkerCount; i++ {
		go e.runBroadcastWorker()
	}

	e.started = true
	return nil
}

// Emit delivers msg to the topic, running local delivery then broker dispatch.
func (e *eventBus) Emit(ctx context.Context, topic string, msg Message) error {
	cfg := e.getTopicConfig(topic)

	if err := e.runBeforePublish(ctx, topic, msg, cfg); err != nil {
		return err
	}

	if err := e.broadcast(ctx, topic, msg, cfg); err != nil {
		return err
	}

	return nil
}

func (e *eventBus) Subscribe(topic string, handler Handler) {
	cfg := e.getTopicConfig(topic)

	// applyRetry wraps only the handler; applyMiddleware wraps the retry loop.
	// Order: BeforeHandle → [retry(handler)] → AfterHandle
	withRetry := applyRetry(handler, cfg.Retry, e.fallback, topic, e.publishTimeout)
	wrapped := applyMiddleware(withRetry, cfg.Middleware)

	if cfg.ConsumeFromLocal && e.local != nil {
		e.local.Subscribe(topic, wrapped)
	}

	if cfg.ConsumeFromBroker {
		e.subscribeBrokers(topic, wrapped, cfg)
	}
}

// subscribeBrokers subscribes handler on the broker(s) targeted by cfg:
// the named brokers in cfg.Brokers when set, otherwise Config.Broker.
// Subscribe has no error return, so failures (unknown broker name, adapter
// Subscribe error) are logged instead of being silently dropped.
func (e *eventBus) subscribeBrokers(topic string, handler Handler, cfg TopicConfig) {
	var targets []resolvedBroker
	if len(cfg.Brokers) == 0 {
		if e.broker == nil {
			return
		}
		targets = []resolvedBroker{{name: "default", adapter: e.broker}}
	} else {
		resolved, err := e.resolveBrokers(cfg.Brokers)
		if err != nil {
			log.Printf("[EventBus] subscribe topic %q: %v", topic, err)
			return
		}
		targets = resolved
	}

	for _, rb := range targets {
		go func(rb resolvedBroker) {
			if err := rb.adapter.Subscribe(e.ctx, topic, handler); err != nil {
				log.Printf("[EventBus] subscribe topic %q on broker %q failed: %v", topic, rb.name, err)
			}
		}(rb)
	}
}

// Close stops the bus: local handlers are drained first (they may still Emit
// to brokers), then queued broker publishes are flushed, then every broker is
// disconnected. It is safe to call more than once; later calls return the
// first call's result.
func (e *eventBus) Close() error {
	e.closeOnce.Do(func() { e.closeErr = e.close() })
	return e.closeErr
}

func (e *eventBus) close() error {
	// Local first: its handlers commonly forward to brokers (pipelines), and
	// those publishes must still go through below.
	if e.local != nil {
		e.local.Close()
	}

	if e.cancel != nil {
		e.cancel()
	}

	// From here on publishToBroker publishes synchronously. Taking the write
	// lock waits for any enqueue in progress, so the drain below sees it.
	e.queueMu.Lock()
	e.queueClosed = true
	e.queueMu.Unlock()

	// Wait for broadcast workers to finish their current job, then drain
	// any remaining items in the queue before disconnecting brokers.
	e.broadcastWg.Wait()
	for len(e.broadcastQueue) > 0 {
		if err := e.publishSync(context.Background(), <-e.broadcastQueue); err != nil {
			log.Printf("[EventBus] %v (message lost: configure Config.Fallback to keep it)", err)
		}
	}

	var errs []error
	disconnected := map[broker.Adapter]bool{}
	for name, b := range e.brokers {
		if disconnected[b] {
			continue
		}
		if err := b.Disconnect(); err != nil {
			errs = append(errs, fmt.Errorf("eventbus: disconnect broker %q: %w", name, err))
		}
		disconnected[b] = true
	}
	if e.broker != nil && !disconnected[e.broker] {
		if err := e.broker.Disconnect(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Broker returns the default broker set via Config.Broker.
func (e *eventBus) Broker() broker.Broker {
	return e.broker
}

// GetBroker returns the named adapter registered in Config.Brokers.
func (e *eventBus) GetBroker(name string) (broker.Adapter, bool) {
	b, ok := e.brokers[name]
	return b, ok
}

// getTopicConfig returns the per-topic config, falling back to the default.
func (e *eventBus) getTopicConfig(topic string) TopicConfig {
	if cfg, ok := e.topicConfigs[topic]; ok {
		return cfg
	}
	return e.defaultCfg
}

// runBeforePublish handles in-process (local) delivery before broker dispatch.
func (e *eventBus) runBeforePublish(ctx context.Context, topic string, msg Message, cfg TopicConfig) error {
	if !cfg.EmitToLocal || e.local == nil {
		return nil
	}
	if err := e.local.Emit(ctx, topic, msg); err != nil {
		return fmt.Errorf("local emit failed: %w", err)
	}
	return nil
}

// broadcast routes the message to the appropriate broker(s) based on TopicConfig.
// Named brokers are resolved synchronously so routing errors surface before any goroutine is spawned.
func (e *eventBus) broadcast(ctx context.Context, topic string, msg Message, cfg TopicConfig) error {
	if !cfg.EmitToBroker {
		return nil
	}

	var targets []resolvedBroker
	if len(cfg.Brokers) == 0 {
		if e.broker == nil {
			return nil
		}
		targets = []resolvedBroker{{name: "default", adapter: e.broker}}
	} else {
		resolved, err := e.resolveBrokers(cfg.Brokers)
		if err != nil {
			return err
		}
		targets = resolved
	}

	var errs []error
	for _, rb := range targets {
		if err := e.publishToBroker(ctx, rb.adapter, rb.name, topic, msg); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// publishToBroker routes a single publish to the worker pool or runs it synchronously.
// Worker pool mode: job is enqueued; a bounded set of workers performs the actual publish.
// Synchronous mode (BroadcastWorkerCount == 0): publish runs in the caller's goroutine,
// and an error is returned when the message could be neither published nor
// stored in the fallback, so the caller knows it was not delivered.
//
// ctx is the Emit caller's: it bounds the wait for room in a full worker pool
// queue and, in synchronous mode, the publish itself (together with
// PublishTimeout). Queued jobs are published later with their own timeout.
func (e *eventBus) publishToBroker(ctx context.Context, b broker.Adapter, name string, topic string, msg Message) error {
	job := broadcastJob{adapter: b, name: name, topic: topic, msg: msg}

	if e.broadcastQueue != nil {
		// Held while enqueueing so Close cannot finish draining the queue
		// in between (a job put on the queue after the drain would be lost).
		e.queueMu.RLock()
		if !e.queueClosed {
			select {
			case e.broadcastQueue <- job:
				e.queueMu.RUnlock()
				return nil
			case <-ctx.Done():
				// Queue full and the caller gave up: not enqueued.
				e.queueMu.RUnlock()
				return fmt.Errorf("eventbus: enqueue publish to broker %q: %w", name, ctx.Err())
			case <-e.ctx.Done():
				// Closing: fall through and publish synchronously.
			}
		}
		e.queueMu.RUnlock()
	}

	return e.publishSync(ctx, job)
}

// handlePublishError forwards a failed publish to the FallbackAdapter when
// configured. It returns an error when the message is not safely stored: no
// fallback configured, or the fallback itself failed.
func (e *eventBus) handlePublishError(ctx context.Context, f FailedPublish) error {
	if e.fallback == nil || e.fallback.Adapter == nil {
		return fmt.Errorf("eventbus: publish to broker %q failed: %w", f.Broker, f.Error)
	}
	if err := e.fallback.Adapter.Store(ctx, f); err != nil {
		return fmt.Errorf("eventbus: publish to broker %q failed (%v) and fallback store failed: %w", f.Broker, f.Error, err)
	}
	return nil
}

// resolveBrokers looks up each named broker from e.brokers.
// Returns a descriptive error if any name is not found.
func (e *eventBus) resolveBrokers(names []string) ([]resolvedBroker, error) {
	out := make([]resolvedBroker, 0, len(names))
	for _, name := range names {
		b, ok := e.brokers[name]
		if !ok {
			return nil, fmt.Errorf("eventbus: broker %q not found in Config.Brokers", name)
		}
		out = append(out, resolvedBroker{name: name, adapter: b})
	}
	return out, nil
}
