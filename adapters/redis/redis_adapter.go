package redis

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	"github.com/budimanlai/go-message-broker/internal/safecall"
	"github.com/go-redis/redis/v8"
)

const (
	defaultMaxRetries          = 5
	defaultMinRetryBackoff     = 100 * time.Millisecond
	defaultMaxRetryBackoff     = 5 * time.Second
	defaultHealthCheckInterval = 15 * time.Second
	defaultConcurrency         = 10
)

type RedisAdapter struct {
	client              *redis.Client
	opts                *redis.Options
	isShared            bool
	healthCheckInterval time.Duration

	// concurrency is the number of goroutines processing messages per
	// subscription. 1 processes messages one at a time, in order.
	concurrency int

	// stopCh is closed by Disconnect to stop every subscription; subWg
	// tracks them so Disconnect waits for in-flight handlers and closes
	// their PubSub connections.
	stopMu  sync.Mutex
	stopped bool
	stopCh  chan struct{}
	subWg   sync.WaitGroup
}

var (
	errNotConnected = errors.New("redis: adapter not connected, call Connect first")
	errDisconnected = errors.New("redis: adapter disconnected")
)

// Ensure RedisAdapter implements broker.Broker
var _ broker.Broker = (*RedisAdapter)(nil)

func NewRedisAdapter(config map[string]interface{}) (broker.Broker, error) {
	healthCheckInterval := defaultHealthCheckInterval
	if v, ok := config["health_check_interval"].(time.Duration); ok && v > 0 {
		healthCheckInterval = v
	}

	concurrency := defaultConcurrency
	if v, ok := config["concurrency"].(int); ok && v > 0 {
		concurrency = v
	}

	if client, ok := config["redis_client"].(*redis.Client); ok {
		return &RedisAdapter{
			client:              client,
			isShared:            true,
			healthCheckInterval: healthCheckInterval,
			concurrency:         concurrency,
			stopCh:              make(chan struct{}),
		}, nil
	}

	addr, _ := config["addr"].(string)
	password, _ := config["password"].(string)
	db, _ := config["db"].(int)

	maxRetries := defaultMaxRetries
	if v, ok := config["max_retries"].(int); ok && v >= 0 {
		maxRetries = v
	}

	minRetryBackoff := defaultMinRetryBackoff
	if v, ok := config["min_retry_backoff"].(time.Duration); ok && v > 0 {
		minRetryBackoff = v
	}

	maxRetryBackoff := defaultMaxRetryBackoff
	if v, ok := config["max_retry_backoff"].(time.Duration); ok && v > 0 {
		maxRetryBackoff = v
	}

	opts := &redis.Options{
		Addr:            addr,
		Password:        password,
		DB:              db,
		MaxRetries:      maxRetries,
		MinRetryBackoff: minRetryBackoff,
		MaxRetryBackoff: maxRetryBackoff,
	}

	return &RedisAdapter{
		opts:                opts,
		healthCheckInterval: healthCheckInterval,
		concurrency:         concurrency,
		stopCh:              make(chan struct{}),
	}, nil
}

func (r *RedisAdapter) Connect() error {
	if r.isShared {
		return r.client.Ping(context.Background()).Err()
	}
	r.client = redis.NewClient(r.opts)
	return r.client.Ping(context.Background()).Err()
}

// Client returns the underlying *redis.Client so the application can reuse
// the same connection pool for its own Redis commands (GET/SET, etc.).
//
// For a non-shared adapter the client is created in Connect, so Client
// returns nil before Connect has been called. For a shared adapter it returns
// the client passed via the "redis_client" config key.
//
// The client is owned by the adapter (unless shared): do not call Close on it;
// use Disconnect instead. *redis.Client manages its own pool and reconnects
// transparently, so the returned value is safe to keep and use concurrently.
func (r *RedisAdapter) Client() *redis.Client {
	return r.client
}

// Disconnect stops all subscriptions (waiting for in-flight handlers, whose
// ctx is cancelled) and closes the client unless it is shared.
func (r *RedisAdapter) Disconnect() error {
	r.stopMu.Lock()
	if !r.stopped {
		r.stopped = true
		close(r.stopCh)
	}
	r.stopMu.Unlock()
	r.subWg.Wait()

	if r.isShared {
		return nil
	}
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}

// Publish sends msg to topic. The underlying client is configured with
// MaxRetries/backoff (see NewRedisAdapter), so transient connection errors
// (e.g. a broker restart) are retried automatically before an error
// surfaces to the caller.
func (r *RedisAdapter) Publish(ctx context.Context, topic string, msg broker.Message) error {
	if r.client == nil {
		return errNotConnected
	}
	return r.client.Publish(ctx, topic, msg.Payload).Err()
}

// Subscribe listens on topic and dispatches messages to handler.
// go-redis's PubSub automatically reconnects and resubscribes on network
// errors (with periodic health-check pings), so the subscription survives
// broker restarts/connection drops without extra logic here. ctx
// cancellation closes the subscription and stops the goroutine.
func (r *RedisAdapter) Subscribe(ctx context.Context, topic string, handler broker.Handler) error {
	if r.client == nil {
		return errNotConnected
	}
	// Register with subWg under stopMu so Disconnect either sees this
	// subscription (and waits for it) or this call sees the disconnect.
	r.stopMu.Lock()
	if r.stopped {
		r.stopMu.Unlock()
		return errDisconnected
	}
	r.subWg.Add(1)
	r.stopMu.Unlock()
	registered := false
	defer func() {
		if !registered {
			r.subWg.Done()
		}
	}()

	// Stop on ctx cancellation or Disconnect, whichever comes first.
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-r.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	pubsub := r.client.Subscribe(ctx, topic)

	// Wait for confirmation that subscription is created
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		cancel()
		return err
	}

	ch := pubsub.Channel(redis.WithChannelHealthCheckInterval(r.healthCheckInterval))

	// Dispatch messages to r.concurrency worker goroutines; with
	// concurrency 1 they are handled one at a time, in arrival order.
	registered = true
	go func() {
		defer r.subWg.Done()
		defer cancel()
		defer func() {
			_ = pubsub.Close()
		}()

		jobs := make(chan *redis.Message)
		var wg sync.WaitGroup
		for i := 0; i < r.concurrency; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for msg := range jobs {
					m := broker.Message{
						Topic:   topic,
						Payload: []byte(msg.Payload),
						Headers: make(map[string]string),
					}
					if err := safecall.Handle(ctx, handler, m); err != nil {
						log.Printf("[Redis] handler error on topic %s: %v", topic, err)
					}
				}
			}()
		}
		// Let in-flight handlers finish before the subscription is closed.
		defer func() {
			close(jobs)
			wg.Wait()
		}()

		for {
			select {
			case <-ctx.Done():
				log.Printf("[Redis] stop subscriber: %s", topic)
				return

			case msg, ok := <-ch:
				if !ok {
					return
				}
				select {
				case jobs <- msg:
				case <-ctx.Done():
					log.Printf("[Redis] stop subscriber: %s", topic)
					return
				}
			}
		}
	}()

	return nil
}

func init() {
	broker.Register("redis", NewRedisAdapter)
}
