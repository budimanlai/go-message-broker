package rabbitmq

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestIsRecoverable(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil error", nil, false},
		{"amqp ErrClosed", amqp.ErrClosed, true},
		{"wrapped amqp ErrClosed", errors.New("wrap: " + amqp.ErrClosed.Error()), false},
		{"generic amqp.Error", &amqp.Error{Code: 320, Reason: "CONNECTION_FORCED"}, true},
		{"unrelated error", errors.New("boom"), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRecoverable(tc.err); got != tc.want {
				t.Errorf("isRecoverable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestConnection_NonSharedBeforeConnectIsNil(t *testing.T) {
	b, err := NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://localhost"})
	if err != nil {
		t.Fatal(err)
	}
	r := b.(*RabbitMQAdapter)
	if r.Connection() != nil {
		t.Error("Connection() before Connect should be nil")
	}
	if _, err := r.Channel(); err == nil {
		t.Error("Channel() before Connect should return an error")
	}
}

func TestConnection_SharedReturnsSameConnection(t *testing.T) {
	conn := &amqp.Connection{}
	b, err := NewRabbitMQAdapter(map[string]interface{}{"amqp_connection": conn})
	if err != nil {
		t.Fatal(err)
	}
	if got := b.(*RabbitMQAdapter).Connection(); got != conn {
		t.Errorf("Connection() = %p, want shared %p", got, conn)
	}
}

func TestRetryCount(t *testing.T) {
	cases := []struct {
		name string
		h    amqp.Table
		want int
	}{
		{"nil headers", nil, 0},
		{"missing", amqp.Table{"other": "x"}, 0},
		{"int32", amqp.Table{retryCountHeader: int32(2)}, 2},
		{"int64", amqp.Table{retryCountHeader: int64(5)}, 5},
		{"int", amqp.Table{retryCountHeader: 1}, 1},
		{"uint8", amqp.Table{retryCountHeader: uint8(3)}, 3},
		{"wrong type", amqp.Table{retryCountHeader: "2"}, 0},
		// Headers come from any publisher: clamp so a forged value cannot
		// buy extra redeliveries or overflow int32 when incremented.
		{"negative", amqp.Table{retryCountHeader: int32(math.MinInt32)}, 0},
		{"negative int64", amqp.Table{retryCountHeader: int64(-5)}, 0},
		{"huge int64", amqp.Table{retryCountHeader: int64(math.MaxInt64)}, maxHeaderCount},
		{"huge uint64", amqp.Table{retryCountHeader: uint64(math.MaxUint64)}, maxHeaderCount},
		{"max int32", amqp.Table{retryCountHeader: int32(math.MaxInt32)}, maxHeaderCount},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := retryCount(tc.h); got != tc.want {
				t.Errorf("retryCount = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestMaxRedeliveryConfig(t *testing.T) {
	b, _ := NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x"})
	if got := b.(*RabbitMQAdapter).maxRedelivery; got != defaultMaxRedelivery {
		t.Errorf("default maxRedelivery = %d, want %d", got, defaultMaxRedelivery)
	}
	b, _ = NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x", "max_redelivery": 0})
	if got := b.(*RabbitMQAdapter).maxRedelivery; got != 0 {
		t.Errorf("explicit max_redelivery 0 = %d, want 0", got)
	}
}

func TestConcurrencyAndFailoverConfig(t *testing.T) {
	b, _ := NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x", "worker_name": "svc", "pool_limit": 7})
	r := b.(*RabbitMQAdapter)
	if r.concurrency != 7 {
		t.Errorf("default concurrency = %d, want pool_limit (7)", r.concurrency)
	}
	if r.dropOnMaxRedelivery {
		t.Error("default must keep failed messages (failover), not drop them")
	}
	if got := r.FailoverQueueName("payment.created"); got != "svc.payment.created.failed" {
		t.Errorf("FailoverQueueName = %q", got)
	}

	b, _ = NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x", "concurrency": 1, "drop_on_max_redelivery": true})
	r = b.(*RabbitMQAdapter)
	if r.concurrency != 1 || !r.dropOnMaxRedelivery {
		t.Errorf("concurrency=%d drop=%v, want 1/true", r.concurrency, r.dropOnMaxRedelivery)
	}
}

func TestRetryFailed_NotConnected(t *testing.T) {
	b, _ := NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x"})
	if _, err := b.(*RabbitMQAdapter).RetryFailed(context.Background(), "t", 0); err == nil {
		t.Error("RetryFailed before Connect should return an error")
	}
}

func TestFailedAtAndFailoverRetryConfig(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	if got, ok := failedAt(amqp.Table{failedAtHeader: now.Format(time.RFC3339)}); !ok || !got.Equal(now) {
		t.Errorf("failedAt = %v %v", got, ok)
	}
	if _, ok := failedAt(amqp.Table{}); ok {
		t.Error("missing header should report false")
	}
	if got := intHeader(amqp.Table{failoverRetriesHeader: int32(4)}, failoverRetriesHeader); got != 4 {
		t.Errorf("intHeader = %d", got)
	}

	b, _ := NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x"})
	if got := b.(*RabbitMQAdapter).failoverRetryInterval; got != 0 {
		t.Errorf("default failoverRetryInterval = %v, want 0 (manual)", got)
	}
	b, _ = NewRabbitMQAdapter(map[string]interface{}{"url": "amqp://x", "failover_retry_interval": time.Minute})
	if got := b.(*RabbitMQAdapter).failoverRetryInterval; got != time.Minute {
		t.Errorf("failoverRetryInterval = %v", got)
	}
}
