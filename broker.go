// Package gomessagebroker is a broker-agnostic messaging library: one
// Broker interface with adapters for RabbitMQ, Redis Pub/Sub and SQL
// databases (subpackages under adapters/), plus an EventBus (package
// eventbus) for in-process and multi-broker routing.
//
// Adapters register themselves in their init function; import the adapter
// package (usually with a blank import) and create it with New:
//
//	import _ "github.com/budimanlai/go-message-broker/adapters/rabbitmq"
//
//	b, err := gomessagebroker.New("rabbitmq", map[string]interface{}{"url": "amqp://..."})
package gomessagebroker

import "context"

// Broker is implemented by every adapter.
//
// Connect must be called before Publish (Subscribe may be called before
// Connect only where the adapter documents it, e.g. RabbitMQ). Disconnect
// stops all subscriptions and releases the connection unless it was passed
// in as a shared connection. Delivery is at-least-once for durable adapters,
// so handlers must be idempotent.
type Broker interface {
	Connect() error
	Disconnect() error
	Publish(ctx context.Context, topic string, msg Message) error
	Subscribe(ctx context.Context, topic string, handler Handler) error
}

// Adapter is an alias for Broker, used in multi-broker configurations.
type Adapter = Broker
