package redis

import (
	"context"
	"log"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	"github.com/go-redis/redis/v8"
)

const (
	defaultMaxRetries          = 5
	defaultMinRetryBackoff     = 100 * time.Millisecond
	defaultMaxRetryBackoff     = 5 * time.Second
	defaultHealthCheckInterval = 15 * time.Second
)

type RedisAdapter struct {
	client              *redis.Client
	opts                *redis.Options
	isShared            bool
	healthCheckInterval time.Duration
}

// Ensure RedisAdapter implements broker.Broker
var _ broker.Broker = (*RedisAdapter)(nil)

func NewRedisAdapter(config map[string]interface{}) (broker.Broker, error) {
	healthCheckInterval := defaultHealthCheckInterval
	if v, ok := config["health_check_interval"].(time.Duration); ok && v > 0 {
		healthCheckInterval = v
	}

	if client, ok := config["redis_client"].(*redis.Client); ok {
		return &RedisAdapter{
			client:              client,
			isShared:            true,
			healthCheckInterval: healthCheckInterval,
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

func (r *RedisAdapter) Disconnect() error {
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
	return r.client.Publish(ctx, topic, msg.Payload).Err()
}

// Subscribe listens on topic and dispatches messages to handler.
// go-redis's PubSub automatically reconnects and resubscribes on network
// errors (with periodic health-check pings), so the subscription survives
// broker restarts/connection drops without extra logic here. ctx
// cancellation closes the subscription and stops the goroutine.
func (r *RedisAdapter) Subscribe(ctx context.Context, topic string, handler broker.Handler) error {
	pubsub := r.client.Subscribe(ctx, topic)

	// Wait for confirmation that subscription is created
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return err
	}

	ch := pubsub.Channel(redis.WithChannelHealthCheckInterval(r.healthCheckInterval))

	// Process messages in a background goroutine
	go func() {
		defer func() {
			_ = pubsub.Close()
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

				m := broker.Message{
					Topic:   topic,
					Payload: []byte(msg.Payload),
					Headers: make(map[string]string),
				}
				if err := handler(ctx, m); err != nil {
					log.Printf("[Redis] handler error on topic %s: %v", topic, err)
				}
			}
		}
	}()

	return nil
}

func init() {
	broker.Register("redis", NewRedisAdapter)
}
