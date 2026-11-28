//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

func queueLen(t *testing.T, r *RabbitMQAdapter, name string) int {
	t.Helper()
	ch, err := r.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// A panicking handler must not kill the process; the message goes through
// the normal redelivery budget and ends up in the failover queue.
func TestIntegration_HandlerPanicGoesToFailover(t *testing.T) {
	topic := uniq("it.panic")
	r := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": uniq("w"), "max_redelivery": 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls int32
	subscribeAndWait(t, ctx, r, topic, func(context.Context, broker.Message) error {
		atomic.AddInt32(&calls, 1)
		panic("bad payload")
	})
	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 10*time.Second, func() bool { return queueLen(t, r, r.FailoverQueueName(topic)) == 1 },
		"panicking message did not reach the failover queue")
	if c := atomic.LoadInt32(&calls); c != 2 {
		t.Errorf("handler calls = %d, want 2 (1 + max_redelivery)", c)
	}
	// The original must be acked from the main queue, not just copied.
	waitUntil(t, 10*time.Second, func() bool { return queueLen(t, r, r.queueName(topic)) == 0 },
		"original message still in the main queue after moving it to failover")
}

// Shutdown while a handler fails: the retry copy must be published exactly
// once and the original acked, not both (duplicate).
func TestIntegration_FailureDuringShutdownNoDuplicate(t *testing.T) {
	topic := uniq("it.shutdown")
	r := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": uniq("w")})
	ctx, cancel := context.WithCancel(context.Background())

	started := make(chan struct{}, 1)
	subscribeAndWait(t, ctx, r, topic, func(hctx context.Context, _ broker.Message) error {
		started <- struct{}{}
		<-hctx.Done() // e.g. a downstream call aborted by shutdown
		return errors.New("aborted")
	})
	if err := r.Publish(context.Background(), topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("handler not called")
	}
	cancel()

	q := r.queueName(topic)
	time.Sleep(time.Second) // consumer stops, channel closes, unacked msgs return
	if n := queueLen(t, r, q); n != 1 {
		t.Fatalf("queue %s holds %d messages, want exactly 1", q, n)
	}
}

// Deleting the queue makes the broker cancel the consumer while the
// connection stays up; the consumer must come back on its own.
func TestIntegration_ConsumerResumesAfterChannelLevelClose(t *testing.T) {
	topic := uniq("it.chclose")
	r := newConnected(t, map[string]interface{}{
		"url": rabbitURL(t), "worker_name": uniq("w"), "reconnect_min_interval": 200 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := make(chan broker.Message, 4)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil })

	ch, err := r.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDelete(r.queueName(topic), false, false, false); err != nil {
		t.Fatal(err)
	}
	_ = ch.Close()

	// Wait until the consumer has re-declared its queue.
	waitUntil(t, 10*time.Second, func() bool {
		c, err := r.Channel()
		if err != nil {
			return false
		}
		defer c.Close()
		q, err := c.QueueDeclarePassive(r.queueName(topic), true, false, false, false, nil)
		return err == nil && q.Consumers == 1
	}, "consumer did not resume after its channel was closed")

	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("after"))); err != nil {
		t.Fatal(err)
	}
	if m := recv(t, got); string(m.Payload) != "after" {
		t.Errorf("payload = %q", m.Payload)
	}
}

// A closed publish channel on a live connection is reopened instead of
// failing every Publish until a reconnect that never comes.
func TestIntegration_PublishReopensClosedChannel(t *testing.T) {
	topic := uniq("it.pubreopen")
	r := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": uniq("w")})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := make(chan broker.Message, 1)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil })

	r.mu.RLock()
	_ = r.pubChannel.Close()
	r.mu.RUnlock()

	pctx, pcancel := context.WithTimeout(ctx, 3*time.Second)
	defer pcancel()
	if err := r.Publish(pctx, topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatalf("Publish after channel close: %v", err)
	}
	recv(t, got)
}

func TestIntegration_PublishWithCancelledCtxSendsNothing(t *testing.T) {
	topic := uniq("it.pubcancel")
	r := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": uniq("w")})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int32
	subscribeAndWait(t, ctx, r, topic, func(context.Context, broker.Message) error { atomic.AddInt32(&calls, 1); return nil })

	dead, deadCancel := context.WithCancel(context.Background())
	deadCancel()
	if err := r.Publish(dead, topic, broker.NewMessage(topic, []byte("x"))); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	time.Sleep(time.Second)
	if c := atomic.LoadInt32(&calls); c != 0 {
		t.Fatalf("message delivered %d time(s) although Publish reported failure", c)
	}
}

// Disconnect must stop consumers even when their ctx is never cancelled,
// including on a shared connection (which Disconnect does not close).
func TestIntegration_DisconnectStopsConsumerOnSharedConnection(t *testing.T) {
	owner := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": uniq("owner")})
	worker := uniq("w")
	topic := uniq("it.discshared")
	r := newConnected(t, map[string]interface{}{"amqp_connection": owner.Connection(), "worker_name": worker})

	var calls int32
	subscribeAndWait(t, context.Background(), r, topic, func(context.Context, broker.Message) error {
		atomic.AddInt32(&calls, 1)
		return nil
	})
	if err := r.Disconnect(); err != nil {
		t.Fatal(err)
	}

	queue := worker + "." + topic
	ch, err := owner.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if q.Consumers != 0 {
		t.Fatalf("%d consumer(s) still attached after Disconnect", q.Consumers)
	}
	if err := owner.Publish(context.Background(), topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if c := atomic.LoadInt32(&calls); c != 0 {
		t.Fatalf("handler called %d time(s) after Disconnect", c)
	}
	if err := r.Subscribe(context.Background(), topic, func(context.Context, broker.Message) error { return nil }); err == nil {
		t.Fatal("Subscribe after Disconnect should fail")
	}
}

// Disconnect waits for in-flight handlers so their ack reaches the broker;
// otherwise a message that was fully processed is redelivered.
func TestIntegration_DisconnectWaitsForInFlightAck(t *testing.T) {
	worker := uniq("w")
	topic := uniq("it.discack")
	r := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": worker})

	started := make(chan struct{}, 1)
	subscribeAndWait(t, context.Background(), r, topic, func(context.Context, broker.Message) error {
		started <- struct{}{}
		time.Sleep(time.Second) // still working when Disconnect is called
		return nil
	})
	if err := r.Publish(context.Background(), topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("handler not called")
	}
	if err := r.Disconnect(); err != nil {
		t.Fatal(err)
	}

	check := newConnected(t, map[string]interface{}{"url": rabbitURL(t), "worker_name": uniq("check")})
	time.Sleep(300 * time.Millisecond)
	if n := queueLen(t, check, worker+"."+topic); n != 0 {
		t.Fatalf("processed message back in the queue (%d), its ack was lost", n)
	}
}
