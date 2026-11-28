package gomessagebroker

import "context"

// Queue is a point-to-point queue abstraction. It is not implemented by the
// bundled adapters, which use Broker (publish/subscribe) instead.
type Queue interface {
	Push(ctx context.Context, queue string, msg []byte) error
	Consume(ctx context.Context, queue string, handler Handler) error
}
