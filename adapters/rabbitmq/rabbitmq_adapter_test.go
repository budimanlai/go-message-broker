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
