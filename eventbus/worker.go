package eventbus

import (
	"context"
	"log"
	"time"

	broker "github.com/budimanlai/go-message-broker"
)

// broadcastJob is a single unit of work for the broker worker pool.
type broadcastJob struct {
	adapter broker.Adapter
	name    string
	topic   string
	msg     Message
}

// runBroadcastWorker processes jobs from the broadcast queue until the context is cancelled.
func (e *eventBus) runBroadcastWorker() {
	defer e.broadcastWg.Done()
	for {
		select {
		case <-e.ctx.Done():
			return
		case job := <-e.broadcastQueue:
			if err := e.publishSync(context.Background(), job); err != nil {
				// Worker pool mode cannot return errors to Emit callers.
				log.Printf("[EventBus] %v (message lost: configure Config.Fallback to keep it)", err)
			}
		}
	}
}

// publishSync executes a single publish and forwards any error to the fallback handler.
// It is the shared execution path for both synchronous mode and worker pool mode.
// It returns an error only when the message was neither published nor stored
// in the fallback. The publish is bounded by parent and PublishTimeout,
// whichever ends first; the fallback always gets a fresh context.
func (e *eventBus) publishSync(parent context.Context, job broadcastJob) error {
	ctx, cancel := context.WithTimeout(parent, e.publishTimeout)
	defer cancel()

	if err := job.adapter.Publish(ctx, job.topic, job.msg); err != nil {
		// Fresh context: the publish may have failed because ctx expired.
		fbCtx, fbCancel := context.WithTimeout(context.Background(), e.publishTimeout)
		defer fbCancel()
		return e.handlePublishError(fbCtx, FailedPublish{
			Topic:   job.topic,
			Broker:  job.name,
			Message: job.msg,
			Error:   err,
			Time:    time.Now(),
		})
	}
	return nil
}
