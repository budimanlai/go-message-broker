// Package safecall runs message handlers so that a panic is turned into an
// error instead of crashing the whole process.
package safecall

import (
	"context"
	"fmt"
	"log"
	"runtime/debug"

	broker "github.com/budimanlai/go-message-broker"
)

// Handle calls h and converts a panic into an error. The caller then treats
// it like any other handler failure (redelivery, retry count, failover), so a
// message that always panics cannot crash-loop the process: it goes through
// the normal retry budget and ends up failed / in the failover queue.
func Handle(ctx context.Context, h broker.Handler, msg broker.Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[go-message-broker] handler panic on topic %q: %v\n%s", msg.Topic, r, debug.Stack())
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, msg)
}
