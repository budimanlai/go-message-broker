package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultExchange = "eventbus"

const (
	defaultReconnectMinInterval = 1 * time.Second
	defaultReconnectMaxInterval = 30 * time.Second
)

type RabbitMQAdapter struct {
	url        string
	isShared   bool
	poolLimit  int
	workerName string

	reconnectMinInterval time.Duration
	reconnectMaxInterval time.Duration

	mu         sync.RWMutex
	conn       *amqp.Connection
	pubChannel *amqp.Channel

	// reconnectedCh is closed (and replaced) every time a new connection is
	// established, letting Publish/Subscribe wait for a fresh connection
	// instead of failing permanently when the broker connection drops.
	reconnectedCh chan struct{}

	stopOnce sync.Once
	stopCh   chan struct{}
}

var _ broker.Broker = (*RabbitMQAdapter)(nil)

func NewRabbitMQAdapter(config map[string]interface{}) (broker.Broker, error) {
	poolLimit := 10
	if v, ok := config["pool_limit"].(int); ok && v > 0 {
		poolLimit = v
	}

	workerName := "default-worker"
	if v, ok := config["worker_name"].(string); ok && v != "" {
		workerName = v
	}

	minInterval := defaultReconnectMinInterval
	if v, ok := config["reconnect_min_interval"].(time.Duration); ok && v > 0 {
		minInterval = v
	}

	maxInterval := defaultReconnectMaxInterval
	if v, ok := config["reconnect_max_interval"].(time.Duration); ok && v > 0 {
		maxInterval = v
	}
	if maxInterval < minInterval {
		maxInterval = minInterval
	}

	if conn, ok := config["amqp_connection"].(*amqp.Connection); ok {
		return &RabbitMQAdapter{
			conn:                 conn,
			isShared:             true,
			poolLimit:            poolLimit,
			workerName:           workerName,
			reconnectMinInterval: minInterval,
			reconnectMaxInterval: maxInterval,
			stopCh:               make(chan struct{}),
			reconnectedCh:        make(chan struct{}),
		}, nil
	}

	url, ok := config["url"].(string)
	if !ok {
		return nil, fmt.Errorf("rabbitmq url required")
	}

	return &RabbitMQAdapter{
		url:                  url,
		poolLimit:            poolLimit,
		workerName:           workerName,
		reconnectMinInterval: minInterval,
		reconnectMaxInterval: maxInterval,
		stopCh:               make(chan struct{}),
		reconnectedCh:        make(chan struct{}),
	}, nil
}

func (r *RabbitMQAdapter) Connect() error {
	if r.isShared {
		if r.conn == nil || r.conn.IsClosed() {
			return fmt.Errorf("shared connection invalid")
		}

		ch, err := r.conn.Channel()
		if err != nil {
			return err
		}
		if err := ch.ExchangeDeclare(defaultExchange, "topic", true, false, false, false, nil); err != nil {
			return err
		}

		r.mu.Lock()
		r.pubChannel = ch
		r.mu.Unlock()

		// Note: shared connections are dialed and owned by the caller, so this
		// adapter has no URL to redial with. If the shared connection drops,
		// reconnecting it is the caller's responsibility.
		return nil
	}

	if err := r.dialAndSetup(); err != nil {
		return err
	}

	go r.superviseConnection()
	return nil
}

// dialAndSetup opens a fresh connection + channel, declares the exchange,
// and atomically swaps it in as the adapter's active connection.
func (r *RabbitMQAdapter) dialAndSetup() error {
	conn, err := amqp.Dial(r.url)
	if err != nil {
		return err
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return err
	}

	if err := ch.ExchangeDeclare(defaultExchange, "topic", true, false, false, false, nil); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}

	r.mu.Lock()
	old := r.conn
	r.conn = conn
	r.pubChannel = ch
	notify := r.reconnectedCh
	r.reconnectedCh = make(chan struct{})
	r.mu.Unlock()

	close(notify)

	if old != nil && !old.IsClosed() {
		_ = old.Close()
	}
	return nil
}

// superviseConnection watches the active connection and triggers a
// reconnect loop whenever it closes unexpectedly.
func (r *RabbitMQAdapter) superviseConnection() {
	for {
		r.mu.RLock()
		conn := r.conn
		r.mu.RUnlock()

		if conn == nil {
			return
		}

		closeCh := conn.NotifyClose(make(chan *amqp.Error, 1))

		select {
		case <-r.stopCh:
			return
		case err := <-closeCh:
			select {
			case <-r.stopCh:
				return
			default:
			}
			log.Printf("[RabbitMQ] connection lost: %v — reconnecting...", err)
			r.reconnectLoop()
		}
	}
}

// reconnectLoop retries dialAndSetup with exponential backoff until it
// succeeds or the adapter is disconnected.
func (r *RabbitMQAdapter) reconnectLoop() {
	backoff := r.reconnectMinInterval
	for {
		select {
		case <-r.stopCh:
			return
		default:
		}

		if err := r.dialAndSetup(); err != nil {
			log.Printf("[RabbitMQ] reconnect attempt failed: %v — retrying in %s", err, backoff)
			select {
			case <-time.After(backoff):
			case <-r.stopCh:
				return
			}
			backoff *= 2
			if backoff > r.reconnectMaxInterval {
				backoff = r.reconnectMaxInterval
			}
			continue
		}

		log.Printf("[RabbitMQ] reconnected to broker")
		return
	}
}

// Connection returns the adapter's current *amqp.Connection so the application
// can open its own channels on it (conn.Channel()) instead of dialing a second
// connection.
//
// For a non-shared adapter the connection is dialed in Connect, so Connection
// returns nil before Connect has been called. For a shared adapter it returns
// the connection passed via the "amqp_connection" config key.
//
// IMPORTANT: a non-shared adapter replaces its connection with a new one every
// time it auto-reconnects, so a previously returned connection may already be
// closed. Call Connection again whenever you need a channel rather than
// caching the result, and check IsClosed() if in doubt. Do not Close the
// returned connection; use Disconnect instead.
func (r *RabbitMQAdapter) Connection() *amqp.Connection {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.conn
}

// Channel opens a new AMQP channel on the adapter's current connection.
// It is a convenience wrapper around Connection().Channel() that returns an
// error instead of panicking when the adapter is not connected. The caller
// owns the returned channel and must Close it when done.
func (r *RabbitMQAdapter) Channel() (*amqp.Channel, error) {
	conn := r.Connection()
	if conn == nil || conn.IsClosed() {
		return nil, fmt.Errorf("rabbitmq: not connected")
	}
	return conn.Channel()
}

func (r *RabbitMQAdapter) Disconnect() error {
	r.stopOnce.Do(func() { close(r.stopCh) })

	r.mu.RLock()
	ch := r.pubChannel
	conn := r.conn
	r.mu.RUnlock()

	if ch != nil {
		_ = ch.Close()
	}
	if !r.isShared && conn != nil {
		return conn.Close()
	}
	return nil
}

func (r *RabbitMQAdapter) Publish(ctx context.Context, topic string, msg broker.Message) error {
	for {
		r.mu.RLock()
		ch := r.pubChannel
		reconnected := r.reconnectedCh
		r.mu.RUnlock()

		if ch == nil {
			return fmt.Errorf("channel not initialized")
		}

		err := ch.PublishWithContext(
			ctx,
			defaultExchange,
			topic,
			false,
			false,
			amqp.Publishing{
				ContentType: "application/json",
				MessageId:   msg.ID,
				Timestamp:   msg.Timestamp,
				Body:        msg.Payload,
			},
		)
		if err == nil {
			return nil
		}

		// Shared connections aren't auto-reconnected by this adapter, and
		// non-recoverable errors shouldn't be retried.
		if r.isShared || !isRecoverable(err) {
			return err
		}

		select {
		case <-reconnected:
			continue // channel was replaced by a reconnect, retry the publish
		case <-ctx.Done():
			return ctx.Err()
		case <-r.stopCh:
			return fmt.Errorf("broker disconnected: %w", err)
		}
	}
}

// isRecoverable reports whether err indicates a closed AMQP channel/connection,
// which a reconnect can resolve.
func isRecoverable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, amqp.ErrClosed) {
		return true
	}
	var amqpErr *amqp.Error
	return errors.As(err, &amqpErr)
}

func (r *RabbitMQAdapter) Subscribe(ctx context.Context, topic string, handler broker.Handler) error {
	go r.consumeLoop(ctx, topic, handler)
	return nil
}

// consumeLoop keeps a consumer running for topic, transparently
// re-declaring the queue/binding and resuming consumption whenever the
// underlying connection is lost and later reconnected.
func (r *RabbitMQAdapter) consumeLoop(ctx context.Context, topic string, handler broker.Handler) {
	for {
		if ctx.Err() != nil {
			return
		}

		r.mu.RLock()
		conn := r.conn
		reconnected := r.reconnectedCh
		r.mu.RUnlock()

		if conn == nil || conn.IsClosed() {
			if !r.waitForReconnectOrDone(ctx, reconnected) {
				return
			}
			continue
		}

		ch, msgs, queueName, consumerTag, err := r.setupConsumer(conn, topic)
		if err != nil {
			log.Printf("[RabbitMQ] setup consumer for topic %q failed: %v", topic, err)
			if !r.waitForReconnectOrDone(ctx, reconnected) {
				return
			}
			continue
		}

		log.Printf("[RabbitMQ] consumer started: %s", queueName)
		r.runConsumer(ctx, ch, msgs, consumerTag, queueName, topic, handler)

		if ctx.Err() != nil {
			return
		}

		log.Printf("[RabbitMQ] consumer %s lost connection — waiting to resume", queueName)
		if !r.waitForReconnectOrDone(ctx, reconnected) {
			return
		}
	}
}

func (r *RabbitMQAdapter) waitForReconnectOrDone(ctx context.Context, reconnected <-chan struct{}) bool {
	select {
	case <-reconnected:
		return true
	case <-ctx.Done():
		return false
	case <-r.stopCh:
		return false
	}
}

// setupConsumer opens a channel on conn, declares/binds the topic queue, and
// starts consuming from it.
func (r *RabbitMQAdapter) setupConsumer(conn *amqp.Connection, topic string) (ch *amqp.Channel, msgs <-chan amqp.Delivery, queueName, consumerTag string, err error) {
	ch, err = conn.Channel()
	if err != nil {
		return nil, nil, "", "", err
	}

	if err = ch.Qos(r.poolLimit, 0, false); err != nil {
		_ = ch.Close()
		return nil, nil, "", "", err
	}

	queueName = fmt.Sprintf("%s.%s", r.workerName, topic)

	q, err := ch.QueueDeclare(
		queueName,
		true, // durable
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		return nil, nil, "", "", err
	}

	if err = ch.QueueBind(q.Name, topic, defaultExchange, false, nil); err != nil {
		_ = ch.Close()
		return nil, nil, "", "", err
	}

	consumerTag = fmt.Sprintf("%s-%d", queueName, time.Now().UnixNano())

	msgs, err = ch.Consume(
		q.Name,
		consumerTag,
		false, // manual ack
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		_ = ch.Close()
		return nil, nil, "", "", err
	}

	return ch, msgs, q.Name, consumerTag, nil
}

// runConsumer processes deliveries until ctx is cancelled or the channel
// closes (e.g. because the connection was lost).
func (r *RabbitMQAdapter) runConsumer(ctx context.Context, ch *amqp.Channel, msgs <-chan amqp.Delivery, consumerTag, queueName, topic string, handler broker.Handler) {
	defer func() {
		_ = ch.Cancel(consumerTag, false)
		_ = ch.Close()
	}()

	for {
		select {
		case <-ctx.Done():
			log.Printf("[RabbitMQ] stop consumer: %s", queueName)
			return

		case d, ok := <-msgs:
			if !ok {
				return
			}

			m := broker.Message{
				ID:        d.MessageId,
				Topic:     topic,
				Payload:   d.Body,
				Headers:   make(map[string]string),
				Timestamp: d.Timestamp,
			}

			if err := handler(ctx, m); err != nil {
				log.Printf("handler error: %v", err)

				// retry simple (requeue)
				_ = d.Nack(false, true)
			} else {
				_ = d.Ack(false)
			}
		}
	}
}

func init() {
	broker.Register("rabbitmq", NewRabbitMQAdapter)
}
