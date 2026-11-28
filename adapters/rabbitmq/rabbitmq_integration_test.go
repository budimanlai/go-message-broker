//go:build integration

package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/budimanlai/go-message-broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Run with:
//
//	GMB_RABBIT_URL=amqp://guest:guest@localhost:5672/ go test -tags integration ./adapters/rabbitmq/
//
// Set GMB_RABBIT_CONTAINER to a docker container name to also run the
// reconnect test (it restarts that container).

func rabbitURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("GMB_RABBIT_URL")
	if url == "" {
		t.Skip("GMB_RABBIT_URL not set")
	}
	return url
}

func uniq(prefix string) string { return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()) }

func newConnected(t *testing.T, cfg map[string]interface{}) *RabbitMQAdapter {
	t.Helper()
	b, err := NewRabbitMQAdapter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Disconnect() })
	return b.(*RabbitMQAdapter)
}

// subscribeAndWait subscribes and gives the consumer time to declare/bind its
// queue so that messages published afterwards are routed to it.
func subscribeAndWait(t *testing.T, ctx context.Context, r *RabbitMQAdapter, topic string, h broker.Handler) {
	t.Helper()
	if err := r.Subscribe(ctx, topic, h); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
}

func recv(t *testing.T, ch <-chan broker.Message) broker.Message {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for message")
		return broker.Message{}
	}
}

func TestIntegration_PublishSubscribe(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.roundtrip")
	r := newConnected(t, map[string]interface{}{"url": url, "worker_name": uniq("w")})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := make(chan broker.Message, 1)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error {
		got <- m
		return nil
	})

	msg := broker.NewMessage(topic, []byte(`{"n":1}`))
	if err := r.Publish(ctx, topic, msg); err != nil {
		t.Fatal(err)
	}
	m := recv(t, got)
	if string(m.Payload) != `{"n":1}` || m.ID != msg.ID || m.Topic != topic {
		t.Errorf("unexpected message: %+v", m)
	}
	if m.Timestamp.Unix() != msg.Timestamp.Unix() {
		t.Errorf("timestamp = %v, want %v", m.Timestamp, msg.Timestamp)
	}
}

func TestIntegration_HandlerErrorRequeues(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.requeue")
	r := newConnected(t, map[string]interface{}{"url": url, "worker_name": uniq("w")})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls int32
	done := make(chan broker.Message, 1)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error {
		if atomic.AddInt32(&calls, 1) < 3 {
			return errors.New("fail")
		}
		done <- m
		return nil
	})

	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatal(err)
	}
	recv(t, done)
	if c := atomic.LoadInt32(&calls); c != 3 {
		t.Errorf("handler calls = %d, want 3", c)
	}
}

// A message that keeps failing is moved to the failover queue (not dropped)
// after max_redelivery, and RetryFailed brings it back for processing.
func TestIntegration_MaxRedeliveryMovesToFailover(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.failover")
	r := newConnected(t, map[string]interface{}{"url": url, "worker_name": uniq("w"), "max_redelivery": 2})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var down atomic.Bool // simulates a downstream service (e.g. payment) being down
	down.Store(true)
	var calls int32
	processed := make(chan broker.Message, 10)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error {
		atomic.AddInt32(&calls, 1)
		if down.Load() {
			return errors.New("payment service down")
		}
		processed <- m
		return nil
	})

	msg := broker.NewMessage(topic, []byte(`{"payment_id":1}`))
	if err := r.Publish(ctx, topic, msg); err != nil {
		t.Fatal(err)
	}

	ch, err := r.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	queueLen := func(name string) int {
		q, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		return q.Messages
	}

	failover := r.FailoverQueueName(topic)
	deadline := time.Now().Add(10 * time.Second)
	for queueLen(failover) != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("message not moved to failover queue %s", failover)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if c := atomic.LoadInt32(&calls); c != 3 {
		t.Errorf("handler calls = %d, want 3 (1 + max_redelivery)", c)
	}

	// The failover copy keeps the payload/ID and records why it failed.
	d, ok, err := ch.Get(failover, false)
	if err != nil || !ok {
		t.Fatalf("get from failover: ok=%v err=%v", ok, err)
	}
	if d.MessageId != msg.ID || string(d.Body) != `{"payment_id":1}` {
		t.Errorf("failover message = %q %q", d.MessageId, d.Body)
	}
	if d.Headers[failedReasonHeader] != "payment service down" || d.Headers[failedAtHeader] == nil {
		t.Errorf("failover headers = %v", d.Headers)
	}
	if d.DeliveryMode != amqp.Persistent {
		t.Errorf("failover message must be persistent, got delivery mode %d", d.DeliveryMode)
	}
	_ = d.Nack(false, true) // put it back

	// Service recovers: retry the failover queue.
	down.Store(false)
	moved, err := r.RetryFailed(ctx, topic, 0)
	if err != nil {
		t.Fatal(err)
	}
	if moved != 1 {
		t.Fatalf("RetryFailed moved %d, want 1", moved)
	}
	if m := recv(t, processed); m.ID != msg.ID {
		t.Errorf("reprocessed ID = %q, want %q", m.ID, msg.ID)
	}
	if n := queueLen(failover); n != 0 {
		t.Errorf("failover queue still has %d message(s)", n)
	}
}

func TestIntegration_DropOnMaxRedelivery(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.drop")
	r := newConnected(t, map[string]interface{}{
		"url": url, "worker_name": uniq("w"), "max_redelivery": 1, "drop_on_max_redelivery": true,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int32
	subscribeAndWait(t, ctx, r, topic, func(context.Context, broker.Message) error {
		atomic.AddInt32(&calls, 1)
		return errors.New("fail")
	})
	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("x"))); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&calls) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("handler not retried")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(time.Second)
	if c := atomic.LoadInt32(&calls); c != 2 {
		t.Errorf("handler calls = %d, want 2", c)
	}

	ch, err := r.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	if _, err := ch.QueueDeclarePassive(r.FailoverQueueName(topic), true, false, false, false, nil); err == nil {
		t.Error("failover queue must not be created when drop_on_max_redelivery is set")
	}
}

// concurrencyProbe is a handler that tracks how many invocations run at once.
type concurrencyProbe struct {
	cur, max int32
	mu       sync.Mutex
	order    []string
	done     chan struct{}
}

func (p *concurrencyProbe) handle(_ context.Context, m broker.Message) error {
	n := atomic.AddInt32(&p.cur, 1)
	for {
		old := atomic.LoadInt32(&p.max)
		if n <= old || atomic.CompareAndSwapInt32(&p.max, old, n) {
			break
		}
	}
	time.Sleep(200 * time.Millisecond)
	atomic.AddInt32(&p.cur, -1)
	p.mu.Lock()
	p.order = append(p.order, string(m.Payload))
	p.mu.Unlock()
	p.done <- struct{}{}
	return nil
}

func runConcurrency(t *testing.T, cfg map[string]interface{}, n int) *concurrencyProbe {
	t.Helper()
	topic := uniq("it.concurrency")
	cfg["url"] = rabbitURL(t)
	cfg["worker_name"] = uniq("w")
	r := newConnected(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p := &concurrencyProbe{done: make(chan struct{}, n)}
	subscribeAndWait(t, ctx, r, topic, p.handle)
	for i := 0; i < n; i++ {
		if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte(fmt.Sprintf("%03d", i)))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		select {
		case <-p.done:
		case <-time.After(20 * time.Second):
			t.Fatalf("processed %d/%d", i, n)
		}
	}
	return p
}

func TestIntegration_ParallelProcessing(t *testing.T) {
	p := runConcurrency(t, map[string]interface{}{"concurrency": 5}, 10)
	if m := atomic.LoadInt32(&p.max); m != 5 {
		t.Errorf("max concurrent handlers = %d, want 5", m)
	}
}

func TestIntegration_SequentialProcessingKeepsOrder(t *testing.T) {
	p := runConcurrency(t, map[string]interface{}{"concurrency": 1}, 8)
	if m := atomic.LoadInt32(&p.max); m != 1 {
		t.Errorf("max concurrent handlers = %d, want 1", m)
	}
	for i, v := range p.order {
		if v != fmt.Sprintf("%03d", i) {
			t.Fatalf("order = %v, want ascending", p.order)
		}
	}
}

func TestIntegration_FanOutPerWorkerName(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.fanout")
	a := newConnected(t, map[string]interface{}{"url": url, "worker_name": uniq("svc-a")})
	b := newConnected(t, map[string]interface{}{"url": url, "worker_name": uniq("svc-b")})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gotA, gotB := make(chan broker.Message, 1), make(chan broker.Message, 1)
	subscribeAndWait(t, ctx, a, topic, func(_ context.Context, m broker.Message) error { gotA <- m; return nil })
	subscribeAndWait(t, ctx, b, topic, func(_ context.Context, m broker.Message) error { gotB <- m; return nil })

	if err := a.Publish(ctx, topic, broker.NewMessage(topic, []byte("hi"))); err != nil {
		t.Fatal(err)
	}
	recv(t, gotA)
	recv(t, gotB)
}

func TestIntegration_SharedConnectionAndGetters(t *testing.T) {
	url := rabbitURL(t)
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	topic := uniq("it.shared")
	r := newConnected(t, map[string]interface{}{"amqp_connection": conn, "worker_name": uniq("w")})

	if r.Connection() != conn {
		t.Fatal("Connection() should return the shared connection")
	}
	ch, err := r.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(uniq("it.app-queue"), false, true, false, false, nil); err != nil {
		t.Fatalf("channel from Channel() unusable: %v", err)
	}
	_ = ch.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Message, 1)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil })
	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("s"))); err != nil {
		t.Fatal(err)
	}
	recv(t, got)

	if err := r.Disconnect(); err != nil {
		t.Fatal(err)
	}
	if conn.IsClosed() {
		t.Error("Disconnect must not close a shared connection")
	}
}

func TestIntegration_SubscribeBeforeConnect(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.early")
	b, err := NewRabbitMQAdapter(map[string]interface{}{"url": url, "worker_name": uniq("w")})
	if err != nil {
		t.Fatal(err)
	}
	r := b.(*RabbitMQAdapter)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Message, 1)
	if err := r.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := r.Connect(); err != nil {
		t.Fatal(err)
	}
	defer r.Disconnect()
	time.Sleep(500 * time.Millisecond)

	if err := r.Publish(ctx, topic, broker.NewMessage(topic, []byte("e"))); err != nil {
		t.Fatal(err)
	}
	recv(t, got)
}

func TestIntegration_ReconnectAfterBrokerRestart(t *testing.T) {
	url := rabbitURL(t)
	container := os.Getenv("GMB_RABBIT_CONTAINER")
	if container == "" {
		t.Skip("GMB_RABBIT_CONTAINER not set")
	}
	topic := uniq("it.reconnect")
	r := newConnected(t, map[string]interface{}{
		"url":                    url,
		"worker_name":            uniq("w"),
		"reconnect_min_interval": 200 * time.Millisecond,
		"reconnect_max_interval": time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Message, 10)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil })

	before := r.Connection()
	if out, err := exec.Command("docker", "restart", container).CombinedOutput(); err != nil {
		t.Fatalf("docker restart: %v %s", err, out)
	}

	// Publish blocks until the adapter reconnects (bounded by ctx).
	pubCtx, pubCancel := context.WithTimeout(ctx, 60*time.Second)
	defer pubCancel()
	if err := r.Publish(pubCtx, topic, broker.NewMessage(topic, []byte("after-restart"))); err != nil {
		t.Fatalf("publish after restart: %v", err)
	}
	if after := r.Connection(); after == before || after.IsClosed() {
		t.Error("Connection() should return the new, open connection after reconnect")
	}

	// The consumer re-declares its queue after reconnect; the message
	// published right after reconnect may race with that, so keep publishing
	// until one is received.
	deadline := time.After(30 * time.Second)
	for {
		select {
		case m := <-got:
			if string(m.Payload) == "after-restart" || string(m.Payload) == "retry" {
				return
			}
		case <-time.After(time.Second):
			_ = r.Publish(ctx, topic, broker.NewMessage(topic, []byte("retry")))
		case <-deadline:
			t.Fatal("subscriber did not resume after broker restart")
		}
	}
}

// Messages waiting in a durable queue must survive a broker restart.
func TestIntegration_MessagesSurviveBrokerRestart(t *testing.T) {
	url := rabbitURL(t)
	container := os.Getenv("GMB_RABBIT_CONTAINER")
	if container == "" {
		t.Skip("GMB_RABBIT_CONTAINER not set")
	}
	topic := uniq("it.persist")
	worker := uniq("w")
	cfg := func() map[string]interface{} {
		return map[string]interface{}{"url": url, "worker_name": worker, "reconnect_min_interval": 200 * time.Millisecond}
	}

	// Declare the queue with a short-lived consumer, then stop consuming.
	r := newConnected(t, cfg())
	subCtx, stop := context.WithCancel(context.Background())
	subscribeAndWait(t, subCtx, r, topic, func(context.Context, broker.Message) error { return nil })
	stop()
	time.Sleep(300 * time.Millisecond)

	msg := broker.NewMessage(topic, []byte("keep-me"))
	if err := r.Publish(context.Background(), topic, msg); err != nil {
		t.Fatal(err)
	}
	_ = r.Disconnect()

	if out, err := exec.Command("docker", "restart", container).CombinedOutput(); err != nil {
		t.Fatalf("docker restart: %v %s", err, out)
	}

	var r2 *RabbitMQAdapter
	deadline := time.Now().Add(60 * time.Second)
	for {
		b, _ := NewRabbitMQAdapter(cfg())
		if err := b.Connect(); err == nil {
			r2 = b.(*RabbitMQAdapter)
			t.Cleanup(func() { _ = r2.Disconnect() })
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("broker did not come back")
		}
		time.Sleep(500 * time.Millisecond)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Message, 1)
	if err := r2.Subscribe(ctx, topic, func(_ context.Context, m broker.Message) error { got <- m; return nil }); err != nil {
		t.Fatal(err)
	}
	if m := recv(t, got); m.ID != msg.ID {
		t.Errorf("got %q, want %q", m.ID, msg.ID)
	}
}

// collectIDs subscribes and records every distinct message ID received.
type idCollector struct {
	mu  sync.Mutex
	ids map[string]int
}

func (c *idCollector) handle(_ context.Context, m broker.Message) error {
	c.mu.Lock()
	c.ids[m.ID]++
	c.mu.Unlock()
	return nil
}

func (c *idCollector) missing(want []string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, id := range want {
		if c.ids[id] == 0 {
			out = append(out, id)
		}
	}
	return out
}

func waitAll(t *testing.T, c *idCollector, want []string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		miss := c.missing(want)
		if len(miss) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d/%d message(s) lost, e.g. %v", len(miss), len(want), miss[0])
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func hardRestart(t *testing.T, container string) {
	t.Helper()
	// -t 0: SIGKILL immediately, no graceful shutdown (simulates a crash / power loss of the process).
	if out, err := exec.Command("docker", "restart", "-t", "0", container).CombinedOutput(); err != nil {
		t.Fatalf("docker restart: %v %s", err, out)
	}
}

func connectWithRetry(t *testing.T, cfg map[string]interface{}) *RabbitMQAdapter {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		b, _ := NewRabbitMQAdapter(cfg)
		if err := b.Connect(); err == nil {
			r := b.(*RabbitMQAdapter)
			t.Cleanup(func() { _ = r.Disconnect() })
			return r
		}
		if time.Now().After(deadline) {
			t.Fatal("broker did not come back")
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// Confirmed messages survive the broker being killed (SIGKILL).
func TestIntegration_NoLoss_BrokerKilled(t *testing.T) {
	url := rabbitURL(t)
	container := os.Getenv("GMB_RABBIT_CONTAINER")
	if container == "" {
		t.Skip("GMB_RABBIT_CONTAINER not set")
	}
	topic, worker := uniq("it.kill"), uniq("w")
	cfg := func() map[string]interface{} {
		return map[string]interface{}{"url": url, "worker_name": worker, "reconnect_min_interval": 200 * time.Millisecond}
	}

	// Declare the queue, then stop consuming so messages pile up.
	r := newConnected(t, cfg())
	subCtx, stop := context.WithCancel(context.Background())
	subscribeAndWait(t, subCtx, r, topic, func(context.Context, broker.Message) error { return nil })
	stop()
	time.Sleep(300 * time.Millisecond)

	const n = 300
	want := make([]string, n)
	for i := range want {
		m := broker.NewMessage(topic, []byte(fmt.Sprintf("%d", i)))
		want[i] = m.ID
		if err := r.Publish(context.Background(), topic, m); err != nil {
			t.Fatal(err)
		}
	}
	_ = r.Disconnect()

	hardRestart(t, container)

	r2 := connectWithRetry(t, cfg())
	c := &idCollector{ids: map[string]int{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := r2.Subscribe(ctx, topic, c.handle); err != nil {
		t.Fatal(err)
	}
	waitAll(t, c, want, 30*time.Second)
}

// Publishing keeps working through a broker crash: every Publish that
// returned nil is delivered (possibly more than once, never zero times).
func TestIntegration_NoLoss_PublishDuringBrokerCrash(t *testing.T) {
	url := rabbitURL(t)
	container := os.Getenv("GMB_RABBIT_CONTAINER")
	if container == "" {
		t.Skip("GMB_RABBIT_CONTAINER not set")
	}
	topic, worker := uniq("it.crashpub"), uniq("w")
	r := newConnected(t, map[string]interface{}{
		"url": url, "worker_name": worker,
		"reconnect_min_interval": 200 * time.Millisecond, "reconnect_max_interval": time.Second,
	})

	c := &idCollector{ids: map[string]int{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	subscribeAndWait(t, ctx, r, topic, c.handle)

	var mu sync.Mutex
	var published []string
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 400; i++ {
			m := broker.NewMessage(topic, []byte(fmt.Sprintf("%d", i)))
			pctx, pcancel := context.WithTimeout(ctx, 60*time.Second)
			err := r.Publish(pctx, topic, m)
			pcancel()
			if err != nil {
				t.Errorf("publish %d: %v", i, err)
				return
			}
			mu.Lock()
			published = append(published, m.ID)
			mu.Unlock()
			time.Sleep(5 * time.Millisecond)
		}
	}()

	time.Sleep(300 * time.Millisecond)
	hardRestart(t, container)
	<-done

	mu.Lock()
	want := append([]string(nil), published...)
	mu.Unlock()
	if len(want) != 400 {
		t.Fatalf("only %d messages published", len(want))
	}
	waitAll(t, c, want, 60*time.Second)
}

// A worker that dies while processing (no ack) does not lose messages: they
// go back to the queue and another instance of the same service gets them.
func TestIntegration_NoLoss_WorkerCrash(t *testing.T) {
	url := rabbitURL(t)
	topic, worker := uniq("it.workercrash"), uniq("w")

	// Worker A on its own connection so we can kill it abruptly.
	connA, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	a := newConnected(t, map[string]interface{}{"amqp_connection": connA, "worker_name": worker, "concurrency": 3})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, 100)
	block := make(chan struct{})
	subscribeAndWait(t, ctx, a, topic, func(context.Context, broker.Message) error {
		started <- struct{}{}
		<-block // never finishes: simulates work in progress when the process dies
		return nil
	})
	defer close(block)

	const n = 20
	want := make([]string, n)
	for i := range want {
		m := broker.NewMessage(topic, []byte(fmt.Sprintf("%d", i)))
		want[i] = m.ID
		if err := a.Publish(ctx, topic, m); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ { // A is busy with 3 messages and has more prefetched
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("worker A did not start processing")
		}
	}

	_ = connA.Close() // worker A dies: nothing acked

	b := newConnected(t, map[string]interface{}{"url": url, "worker_name": worker})
	c := &idCollector{ids: map[string]int{}}
	if err := b.Subscribe(ctx, topic, c.handle); err != nil {
		t.Fatal(err)
	}
	waitAll(t, c, want, 30*time.Second)
}

func TestIntegration_AutoRetryFailover(t *testing.T) {
	url := rabbitURL(t)
	topic := uniq("it.autoretry")
	r := newConnected(t, map[string]interface{}{
		"url": url, "worker_name": uniq("w"),
		"max_redelivery": 0, "failover_retry_interval": time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var down atomic.Bool
	down.Store(true)
	processed := make(chan broker.Message, 1)
	subscribeAndWait(t, ctx, r, topic, func(_ context.Context, m broker.Message) error {
		if down.Load() {
			return errors.New("payment service down")
		}
		processed <- m
		return nil
	})

	msg := broker.NewMessage(topic, []byte("pay"))
	if err := r.Publish(ctx, topic, msg); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // lands in the failover queue
	down.Store(false)                  // payment service recovers

	select {
	case m := <-processed:
		if m.ID != msg.ID {
			t.Errorf("ID = %q, want %q", m.ID, msg.ID)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("message was not retried automatically from the failover queue")
	}
}
