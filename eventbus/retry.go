package eventbus

import (
	"context"
	"fmt"
	"time"

	"github.com/budimanlai/go-message-broker/internal/safecall"
)

// RetryPolicy defines how many times a handler is retried on failure.
// Delay is the wait between attempts; zero means retry immediately.
type RetryPolicy struct {
	MaxRetry int
	Delay    time.Duration
}

// applyRetry wraps handler with a retry loop governed by policy.
// Returns the original handler unchanged when policy is nil or MaxRetry <= 0.
//
// Execution per message:
//
//	attempt 1 … MaxRetry+1 → on success: return nil
//	all attempts fail      → FallbackAdapter.Store succeeds: return nil
//	                         no fallback / Store fails:   return the last error
//
// Returning nil after a successful Store acknowledges the message at the
// broker level, delegating failure ownership to the FallbackAdapter. When the
// message could not be stored, the error is returned so the broker adapter
// keeps the message (RabbitMQ redelivery / failover queue, DB retry/failed
// status) instead of it being acked and lost.
//
// A panicking handler counts as a failed attempt. storeTimeout bounds the
// FallbackAdapter.Store call (Config.PublishTimeout).
func applyRetry(handler Handler, policy *RetryPolicy, fallback *FallbackConfig, topic string, storeTimeout time.Duration) Handler {
	if policy == nil || policy.MaxRetry <= 0 {
		return handler
	}
	return func(ctx context.Context, msg Message) error {
		var lastErr error
		for attempt := 0; attempt <= policy.MaxRetry; attempt++ {
			if lastErr = safecall.Handle(ctx, handler, msg); lastErr == nil {
				return nil
			}
			if policy.Delay > 0 && attempt < policy.MaxRetry {
				select {
				case <-time.After(policy.Delay):
				case <-ctx.Done():
					// Shutting down: stop retrying and fall through to the
					// fallback so the message is not lost.
					attempt = policy.MaxRetry
				}
			}
		}

		// All attempts exhausted: delegate to fallback storage.
		if fallback == nil || fallback.Adapter == nil {
			return lastErr
		}
		// Background context: ctx may already be cancelled (shutdown), and
		// the message must still be stored.
		if storeTimeout <= 0 {
			storeTimeout = defaultPublishTimeout
		}
		storeCtx, cancel := context.WithTimeout(context.Background(), storeTimeout)
		defer cancel()
		if err := fallback.Adapter.Store(storeCtx, FailedPublish{
			Topic:   topic,
			Message: msg,
			Error:   lastErr,
			Time:    time.Now(),
		}); err != nil {
			return fmt.Errorf("handler failed (%v) and fallback store failed: %w", lastErr, err)
		}

		// Stored: return nil so the broker adapter ACKs/completes the message.
		return nil
	}
}
