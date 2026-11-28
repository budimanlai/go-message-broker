package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"sync"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	"github.com/budimanlai/go-message-broker/internal/safecall"
	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultExchange = "eventbus"

const (
	defaultReconnectMinInterval = 1 * time.Second
	defaultReconnectMaxInterval = 30 * time.Second

	// defaultMaxRedelivery is how many times a message whose handler fails is
	// redelivered before it is moved to the failover queue (or dropped when
	// drop_on_max_redelivery is set).
	defaultMaxRedelivery = 3

	// retryCountHeader carries how many times a message has been redelivered
	// after a handler failure.
	retryCountHeader = "x-retry-count"

	// Headers added to messages moved to the failover queue.
	failedReasonHeader = "x-failed-reason"
	failedAtHeader     = "x-failed-at"

	// failoverRetriesHeader counts how many times a message was moved back
	// from the failover queue (manually or automatically).
	failoverRetriesHeader = "x-failover-retries"

	// failoverSuffix is appended to the consumer queue name to form the
	// failover queue: {worker_name}.{topic}.failed
	failoverSuffix = ".failed"

	// republishTimeout bounds the copy a failed delivery is republished with
	// (redelivery / failover). It deliberately does not use the subscriber
	// ctx: on shutdown that ctx is already cancelled, and abandoning the
	// confirm wait after the copy was sent would requeue the original too,
	// duplicating the message.
	republishTimeout = 10 * time.Second
)

type RabbitMQAdapter struct {
	url        string
	isShared   bool
	poolLimit  int
	workerName string

	// maxRedelivery is the number of redeliveries after the first failed
	// attempt; a message is handled at most maxRedelivery+1 times.
	maxRedelivery int

	// dropOnMaxRedelivery discards messages that exhausted maxRedelivery
	// instead of moving them to the failover queue (the default).
	dropOnMaxRedelivery bool

	// concurrency is the number of goroutines processing deliveries per
	// subscription. 1 processes messages one at a time, in order.
	concurrency int

	// failoverRetryInterval, when > 0, makes each subscription move messages
	// that have been in its failover queue for at least this long back to the
	// consumer queue automatically. 0 = only via RetryFailed.
	failoverRetryInterval time.Duration

	reconnectMinInterval time.Duration
	reconnectMaxInterval time.Duration

	mu         sync.RWMutex
	conn       *amqp.Connection
	pubChannel *amqp.Channel

	// reconnectedCh is closed (and replaced) every time a new connection is
	// established, letting Publish/Subscribe wait for a fresh connection
	// instead of failing permanently when the broker connection drops.
	reconnectedCh chan struct{}

	// stopCh is closed by Disconnect. stopMu/stopped serialize that with
	// Subscribe registering on subWg, which tracks every subscription
	// goroutine so Disconnect can wait for in-flight handlers (and their
	// acks) before closing the channels and the connection.
	stopMu  sync.Mutex
	stopped bool
	stopCh  chan struct{}
	subWg   sync.WaitGroup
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

	maxRedelivery := defaultMaxRedelivery
	if v, ok := config["max_redelivery"].(int); ok && v >= 0 {
		maxRedelivery = v
	}

	dropOnMaxRedelivery, _ := config["drop_on_max_redelivery"].(bool)

	// Default: process up to pool_limit messages in parallel.
	concurrency := poolLimit
	if v, ok := config["concurrency"].(int); ok && v > 0 {
		concurrency = v
	}

	failoverRetryInterval, _ := config["failover_retry_interval"].(time.Duration)
	if failoverRetryInterval < 0 {
		failoverRetryInterval = 0
	}

	adapter := &RabbitMQAdapter{
		failoverRetryInterval: failoverRetryInterval,
		poolLimit:             poolLimit,
		workerName:            workerName,
		maxRedelivery:         maxRedelivery,
		dropOnMaxRedelivery:   dropOnMaxRedelivery,
		concurrency:           concurrency,
		reconnectMinInterval:  minInterval,
		reconnectMaxInterval:  maxInterval,
		stopCh:                make(chan struct{}),
		reconnectedCh:         make(chan struct{}),
	}

	if conn, ok := config["amqp_connection"].(*amqp.Connection); ok {
		adapter.conn = conn
		adapter.isShared = true
		return adapter, nil
	}

	url, ok := config["url"].(string)
	if !ok {
		return nil, fmt.Errorf("rabbitmq url required")
	}
	adapter.url = url
	return adapter, nil
}

// queueName returns the consumer queue for topic: {worker_name}.{topic}
func (r *RabbitMQAdapter) queueName(topic string) string {
	return fmt.Sprintf("%s.%s", r.workerName, topic)
}

// FailoverQueueName returns the queue that holds messages for topic which
// exhausted max_redelivery: {worker_name}.{topic}.failed
func (r *RabbitMQAdapter) FailoverQueueName(topic string) string {
	return r.queueName(topic) + failoverSuffix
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
		if err := ch.Confirm(false); err != nil {
			_ = ch.Close()
			return err
		}
		if err := ch.ExchangeDeclare(defaultExchange, "topic", true, false, false, false, nil); err != nil {
			_ = ch.Close()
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

	// Publisher confirms: Publish only reports success once the broker has
	// taken responsibility for the message (persisted it to disk for
	// persistent messages on durable queues).
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}

	if err := ch.ExchangeDeclare(defaultExchange, "topic", true, false, false, false, nil); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}

	r.mu.Lock()
	select {
	case <-r.stopCh:
		// Disconnect ran while we were dialing: drop the new connection
		// instead of leaking it.
		r.mu.Unlock()
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("rabbitmq: adapter disconnected")
	default:
	}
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

// Disconnect stops every subscription (also when its ctx is never
// cancelled, and also on a shared connection), waits for in-flight handlers
// to finish and ack, then closes the publish channel and, unless shared, the
// connection. Subscribe after Disconnect returns an error.
func (r *RabbitMQAdapter) Disconnect() error {
	r.stopMu.Lock()
	if !r.stopped {
		r.stopped = true
		close(r.stopCh)
	}
	r.stopMu.Unlock()
	r.subWg.Wait()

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
	reopened := false
	for {
		// amqp091 ignores ctx when sending, so check it first: a publish with
		// an expired ctx must not reach the broker and then report an error.
		if err := ctx.Err(); err != nil {
			return err
		}

		r.mu.RLock()
		ch := r.pubChannel
		reconnected := r.reconnectedCh
		r.mu.RUnlock()

		if ch == nil {
			return fmt.Errorf("channel not initialized")
		}

		conf, err := ch.PublishWithDeferredConfirmWithContext(
			ctx,
			defaultExchange,
			topic,
			false,
			false,
			amqp.Publishing{
				ContentType: "application/json",
				// Persistent so messages in durable queues survive a broker restart.
				DeliveryMode: amqp.Persistent,
				MessageId:    msg.ID,
				Timestamp:    msg.Timestamp,
				Body:         msg.Payload,
			},
		)
		if err == nil {
			err = waitConfirm(ctx, ch, conf)
			if err == nil {
				return nil
			}
		}

		if !isRecoverable(err) {
			return err
		}

		// A channel-level error (e.g. a channel exception) closes only the
		// publish channel; the connection stays up and no reconnect will
		// happen. Open a new publish channel and retry once per call.
		if !reopened && ch.IsClosed() {
			if rerr := r.reopenPubChannel(ch); rerr == nil {
				reopened = true
				continue
			}
		}

		// Shared connections aren't auto-reconnected by this adapter.
		if r.isShared {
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

// reopenPubChannel replaces the closed publish channel old with a new one on
// the current connection, if the connection is still open and no one else
// has replaced it already.
func (r *RabbitMQAdapter) reopenPubChannel(old *amqp.Channel) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.pubChannel != old {
		return nil // already replaced (reconnect or another publisher)
	}
	select {
	case <-r.stopCh:
		return fmt.Errorf("rabbitmq: adapter disconnected")
	default:
	}
	if r.conn == nil || r.conn.IsClosed() {
		return amqp.ErrClosed
	}
	ch, err := r.conn.Channel()
	if err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return err
	}
	r.pubChannel = ch
	log.Printf("[RabbitMQ] publish channel was closed, reopened it")
	return nil
}

// waitConfirm waits for the broker's publisher confirm. A confirm that never
// arrives because the channel closed (connection lost) is reported as
// amqp.ErrClosed so callers treat it as recoverable and publish again after
// reconnecting. The message may then be delivered twice (at-least-once).
func waitConfirm(ctx context.Context, ch *amqp.Channel, conf *amqp.DeferredConfirmation) error {
	if conf == nil { // channel not in confirm mode
		return nil
	}
	acked, err := conf.WaitContext(ctx)
	if err != nil {
		return err
	}
	if acked {
		return nil
	}
	if ch.IsClosed() {
		return amqp.ErrClosed
	}
	return errors.New("rabbitmq: broker rejected the message (nack)")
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
	autoRetry := r.failoverRetryInterval > 0 && !r.dropOnMaxRedelivery
	n := 1
	if autoRetry {
		n = 2
	}

	r.stopMu.Lock()
	if r.stopped {
		r.stopMu.Unlock()
		return errDisconnected
	}
	r.subWg.Add(n)
	r.stopMu.Unlock()

	// Cancelled on Disconnect too, so the consumer stops and in-flight
	// handlers see the cancellation.
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-r.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	var done sync.WaitGroup
	done.Add(n)
	go func() {
		defer r.subWg.Done()
		defer done.Done()
		r.consumeLoop(ctx, topic, handler)
	}()
	if autoRetry {
		go func() {
			defer r.subWg.Done()
			defer done.Done()
			r.autoRetryFailover(ctx, topic)
		}()
	}
	// Release the ctx (and its watcher) once the subscription has ended.
	go func() {
		done.Wait()
		cancel()
	}()
	return nil
}

var errDisconnected = errors.New("rabbitmq: adapter disconnected")

// autoRetryFailover periodically moves messages that have been in the
// failover queue for at least failoverRetryInterval back to the consumer
// queue, until ctx is cancelled or the adapter is disconnected.
func (r *RabbitMQAdapter) autoRetryFailover(ctx context.Context, topic string) {
	ticker := time.NewTicker(r.failoverRetryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			moved, err := r.retryFailed(ctx, topic, 0, r.failoverRetryInterval)
			if err != nil {
				// Not connected yet / reconnecting, or the consumer has not
				// declared the failover queue yet: try again next tick.
				if ctx.Err() == nil {
					log.Printf("[RabbitMQ] auto retry of failover queue for %q skipped: %v", topic, err)
				}
				continue
			}
			if moved > 0 {
				log.Printf("[RabbitMQ] auto retry: moved %d message(s) from %s back to %s", moved, r.FailoverQueueName(topic), r.queueName(topic))
			}
		}
	}
}

// consumeLoop keeps a consumer running for topic, transparently
// re-declaring the queue/binding and resuming consumption whenever the
// underlying connection is lost and later reconnected.
func (r *RabbitMQAdapter) consumeLoop(ctx context.Context, topic string, handler broker.Handler) {
	delay := r.reconnectMinInterval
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
			if !r.waitToResume(ctx, conn, reconnected, delay) {
				return
			}
			delay = min(delay*2, r.reconnectMaxInterval)
			continue
		}

		log.Printf("[RabbitMQ] consumer started: %s", queueName)
		delay = r.reconnectMinInterval
		r.runConsumer(ctx, ch, msgs, consumerTag, queueName, topic, handler)

		if ctx.Err() != nil {
			return
		}

		log.Printf("[RabbitMQ] consumer %s stopped (channel or connection closed) — waiting to resume", queueName)
		if !r.waitToResume(ctx, conn, reconnected, delay) {
			return
		}
	}
}

// waitToResume waits before the consumer is set up again. When the
// connection is gone it waits for the reconnect. When only the channel was
// closed (channel exception, consumer cancelled by the broker, queue
// deleted) the connection is still up and no reconnect will ever be
// signalled, so it retries after delay instead of waiting forever.
func (r *RabbitMQAdapter) waitToResume(ctx context.Context, conn *amqp.Connection, reconnected <-chan struct{}, delay time.Duration) bool {
	if conn.IsClosed() {
		return r.waitForReconnectOrDone(ctx, reconnected)
	}
	select {
	case <-time.After(delay):
		return true
	case <-reconnected:
		return true
	case <-ctx.Done():
		return false
	case <-r.stopCh:
		return false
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

	// Prefetch at least as many messages as there are workers, otherwise
	// some workers would sit idle.
	prefetch := r.poolLimit
	if r.concurrency > prefetch {
		prefetch = r.concurrency
	}
	// Confirm mode so redelivery/failover republishes are only acked once
	// the broker has the copy (see republish).
	if err = ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, nil, "", "", err
	}
	if err = ch.Qos(prefetch, 0, false); err != nil {
		_ = ch.Close()
		return nil, nil, "", "", err
	}

	queueName = r.queueName(topic)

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

	if !r.dropOnMaxRedelivery {
		// Durable failover queue (not bound to the exchange: only this
		// adapter writes to it, through the default exchange).
		if _, err = ch.QueueDeclare(r.FailoverQueueName(topic), true, false, false, false, nil); err != nil {
			_ = ch.Close()
			return nil, nil, "", "", err
		}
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
// closes (e.g. because the connection was lost). Deliveries are handed to
// r.concurrency worker goroutines; with concurrency 1 they are processed one
// at a time, in queue order.
func (r *RabbitMQAdapter) runConsumer(ctx context.Context, ch *amqp.Channel, msgs <-chan amqp.Delivery, consumerTag, queueName, topic string, handler broker.Handler) {
	defer func() {
		_ = ch.Cancel(consumerTag, false)
		_ = ch.Close()
	}()

	jobs := make(chan amqp.Delivery)
	var wg sync.WaitGroup
	for i := 0; i < r.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range jobs {
				r.handleDelivery(ctx, ch, d, queueName, topic, handler)
			}
		}()
	}
	// Runs before the channel is closed (defers are LIFO), so in-flight
	// handlers can still ack their messages.
	defer func() {
		close(jobs)
		wg.Wait()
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
			select {
			case jobs <- d:
			case <-ctx.Done():
				// Not acked: the broker requeues it when the channel closes.
				log.Printf("[RabbitMQ] stop consumer: %s", queueName)
				return
			}
		}
	}
}

func (r *RabbitMQAdapter) handleDelivery(ctx context.Context, ch *amqp.Channel, d amqp.Delivery, queueName, topic string, handler broker.Handler) {
	m := broker.Message{
		ID:        d.MessageId,
		Topic:     topic,
		Payload:   d.Body,
		Headers:   make(map[string]string),
		Timestamp: d.Timestamp,
	}

	// A panic is handled like an error: otherwise it would kill the process
	// before the retry count is bumped, and the message would be redelivered
	// and crash the restarted process again, forever.
	if err := safecall.Handle(ctx, handler, m); err != nil {
		r.handleFailure(ch, d, queueName, err)
		return
	}
	_ = d.Ack(false)
}

// handleFailure redelivers a message whose handler failed, up to
// maxRedelivery times. After that the message is moved to the failover
// queue (default), where it is kept until RetryFailed moves it back, or
// dropped when drop_on_max_redelivery is set. Either way a message that
// always fails cannot loop forever.
//
// Classic queues do not count redeliveries, so the count is kept in the
// x-retry-count header: the message is republished with the incremented
// count straight to this consumer's own queue (default exchange, routing key
// = queue name, so other services' queues do not get a copy) and the original
// delivery is acked. The retried message goes to the back of the queue.
func (r *RabbitMQAdapter) handleFailure(ch *amqp.Channel, d amqp.Delivery, queueName string, handlerErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), republishTimeout)
	defer cancel()

	retries := retryCount(d.Headers)
	if retries >= r.maxRedelivery {
		if r.dropOnMaxRedelivery {
			log.Printf("[RabbitMQ] dropping message %q from %s after %d redeliveries: %v", d.MessageId, queueName, retries, handlerErr)
			// requeue=false: dead-lettered if the queue has a DLX, otherwise discarded.
			_ = d.Nack(false, false)
			return
		}

		failover := queueName + failoverSuffix
		headers := copyHeaders(d.Headers)
		headers[failedReasonHeader] = handlerErr.Error()
		headers[failedAtHeader] = time.Now().UTC().Format(time.RFC3339)
		if err := republish(ctx, ch, failover, d, headers); err != nil {
			log.Printf("[RabbitMQ] move to failover queue %s failed, requeueing: %v", failover, err)
			_ = d.Nack(false, true)
			return
		}
		log.Printf("[RabbitMQ] message %q moved to failover queue %s after %d redeliveries: %v", d.MessageId, failover, retries, handlerErr)
		_ = d.Ack(false)
		return
	}

	log.Printf("[RabbitMQ] handler error on %s (redelivery %d/%d): %v", queueName, retries+1, r.maxRedelivery, handlerErr)

	headers := copyHeaders(d.Headers)
	headers[retryCountHeader] = int32(retries + 1)
	if err := republish(ctx, ch, queueName, d, headers); err != nil {
		// Could not republish: fall back to a plain requeue so the message
		// is not lost (it keeps its current retry count).
		log.Printf("[RabbitMQ] republish for retry failed, requeueing: %v", err)
		_ = d.Nack(false, true)
		return
	}
	_ = d.Ack(false)
}

// republish publishes a copy of d (same body, ID, timestamp) with headers
// straight to queue through the default exchange, and waits for the broker
// to confirm it. Persistent so it survives a broker restart. Callers ack the
// original delivery only after this returns nil, so the message always exists
// in at least one queue.
func republish(ctx context.Context, ch *amqp.Channel, queue string, d amqp.Delivery, headers amqp.Table) error {
	// amqp091 ignores ctx when sending; never send a copy we will not wait for.
	if err := ctx.Err(); err != nil {
		return err
	}
	conf, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false, amqp.Publishing{
		Headers:      headers,
		ContentType:  d.ContentType,
		DeliveryMode: amqp.Persistent,
		MessageId:    d.MessageId,
		Timestamp:    d.Timestamp,
		Body:         d.Body,
	})
	if err != nil {
		return err
	}
	return waitConfirm(ctx, ch, conf)
}

func copyHeaders(h amqp.Table) amqp.Table {
	out := amqp.Table{}
	for k, v := range h {
		out[k] = v
	}
	return out
}

// RetryFailed moves up to limit messages from topic's failover queue back to
// its consumer queue, so they are processed again with a fresh redelivery
// budget. Use it once the cause of the failures is fixed (e.g. a downstream
// payment service is back up). limit <= 0 moves every message that is in the
// failover queue when the call starts. It returns how many were moved.
//
// Messages that fail again simply end up back in the failover queue. The
// adapter must be connected.
func (r *RabbitMQAdapter) RetryFailed(ctx context.Context, topic string, limit int) (int, error) {
	return r.retryFailed(ctx, topic, limit, 0)
}

// retryFailed implements RetryFailed. Messages that have been in the failover
// queue for less than minAge are left there; since the queue is FIFO, moving
// stops at the first such message.
func (r *RabbitMQAdapter) retryFailed(ctx context.Context, topic string, limit int, minAge time.Duration) (int, error) {
	ch, err := r.Channel()
	if err != nil {
		return 0, err
	}
	defer ch.Close()

	if err := ch.Confirm(false); err != nil {
		return 0, err
	}

	failover := r.FailoverQueueName(topic)
	q, err := ch.QueueDeclarePassive(failover, true, false, false, false, nil)
	if err != nil {
		return 0, fmt.Errorf("rabbitmq: failover queue %s: %w", failover, err)
	}
	// Bound the loop by the count at start so messages that fail again and
	// return to the failover queue during the call are not picked up twice.
	toMove := q.Messages
	if limit > 0 && limit < toMove {
		toMove = limit
	}

	target := r.queueName(topic)
	moved := 0
	for moved < toMove {
		if err := ctx.Err(); err != nil {
			return moved, err
		}
		d, ok, err := ch.Get(failover, false)
		if err != nil {
			return moved, err
		}
		if !ok {
			break // queue drained
		}

		if minAge > 0 {
			if at, ok := failedAt(d.Headers); ok && time.Since(at) < minAge {
				_ = d.Nack(false, true) // too recent: leave it (back at the head)
				break
			}
		}

		headers := copyHeaders(d.Headers)
		delete(headers, retryCountHeader)
		delete(headers, failedReasonHeader)
		delete(headers, failedAtHeader)
		headers[failoverRetriesHeader] = int32(min(intHeader(d.Headers, failoverRetriesHeader)+1, maxHeaderCount))

		if err := republish(ctx, ch, target, d, headers); err != nil {
			_ = d.Nack(false, true) // keep it in the failover queue
			return moved, err
		}
		// Only remove from the failover queue once the broker confirmed the
		// copy, so a message is never lost in between.
		if err := d.Ack(false); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, nil
}

// failedAt parses the x-failed-at header.
func failedAt(h amqp.Table) (time.Time, bool) {
	s, ok := h[failedAtHeader].(string)
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, s)
	return t, err == nil
}

// retryCount reads the x-retry-count header.
func retryCount(h amqp.Table) int { return intHeader(h, retryCountHeader) }

// maxHeaderCount caps counters read from headers so that incrementing them
// and storing them as int32 can never overflow.
const maxHeaderCount = math.MaxInt32 - 1

// intHeader reads a counter header, accepting any integer type a publisher
// (or another AMQP client) might have used. Headers can come from any
// publisher, so the value is clamped to [0, maxHeaderCount]: a negative
// x-retry-count must not buy a message billions of extra redeliveries.
// Missing or non-integer: 0.
func intHeader(h amqp.Table, key string) int {
	var n int64
	switch v := h[key].(type) {
	case int:
		n = int64(v)
	case int8:
		n = int64(v)
	case int16:
		n = int64(v)
	case int32:
		n = int64(v)
	case int64:
		n = v
	case uint8:
		n = int64(v)
	case uint16:
		n = int64(v)
	case uint32:
		n = int64(v)
	case uint64:
		if v > maxHeaderCount {
			return maxHeaderCount
		}
		n = int64(v)
	}
	return int(max(0, min(n, maxHeaderCount)))
}

func init() {
	broker.Register("rabbitmq", NewRabbitMQAdapter)
}
