package gomessagebroker

import "context"

// Handler processes one message. Returning an error reports a failed
// attempt, which the adapter retries according to its own rules (RabbitMQ
// redelivery/failover, DB retry_count/failed; Redis only logs it). A panic
// is recovered and treated like an error. ctx is cancelled when the
// subscription stops.
type Handler func(ctx context.Context, msg Message) error
