package rabbitmq

import (
	"errors"
	"testing"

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
