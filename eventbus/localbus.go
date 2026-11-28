package eventbus

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type LocalBus struct {
	subscribers map[string][]Handler
	channels    map[string]chan Message
	mu          sync.RWMutex
	closed      bool
	wg          sync.WaitGroup
	ctx         context.Context
	cancel      context.CancelFunc
	workerPool  int
	bufferSize  int
}

func NewLocalBus(workerPool int, bufferSize int) *LocalBus {
	if workerPool <= 0 {
		workerPool = 4
	}
	if bufferSize <= 0 {
		bufferSize = 100
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &LocalBus{
		subscribers: make(map[string][]Handler),
		channels:    make(map[string]chan Message),
		ctx:         ctx,
		cancel:      cancel,
		workerPool:  workerPool,
		bufferSize:  bufferSize,
	}
}

func (b *LocalBus) Subscribe(topic string, handler Handler) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.subscribers[topic] = append(b.subscribers[topic], handler)

	if _, ok := b.channels[topic]; !ok {
		ch := make(chan Message, b.bufferSize)
		b.channels[topic] = ch

		for i := 0; i < b.workerPool; i++ {
			b.wg.Add(1)
			go b.startWorker(topic, ch)
		}
	}
}

func (b *LocalBus) Emit(ctx context.Context, topic string, msg Message) error {
	// The read lock is held while sending (non-blocking) so Close cannot
	// mark the bus closed and drain in between; after Close, Emit reports
	// an error instead of queueing a message nobody will process.
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return errLocalBusClosed
	}
	ch, ok := b.channels[topic]
	if !ok {
		return nil
	}

	select {
	case ch <- msg:
		return nil
	default:
		return fmt.Errorf("localbus buffer full for topic: %s", topic)
	}
}

var errLocalBusClosed = errors.New("localbus: closed")

// Close signals all workers to stop, waits until they exit, then drains any
// messages still sitting in channel buffers so they are not silently dropped.
func (b *LocalBus) Close() {
	b.cancel()
	b.wg.Wait()

	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()

	b.mu.RLock()
	defer b.mu.RUnlock()
	for topic, ch := range b.channels {
		handlers := b.subscribers[topic]
		for len(ch) > 0 {
			msg := <-ch
			for _, h := range handlers {
				func(handler Handler) {
					defer func() { recover() }() //nolint:errcheck
					_ = handler(context.Background(), msg)
				}(h)
			}
		}
	}
}

func (b *LocalBus) startWorker(topic string, ch chan Message) {
	defer b.wg.Done()
	for {
		select {
		case <-b.ctx.Done():
			return
		case msg := <-ch:
			b.mu.RLock()
			handlers := b.subscribers[topic]
			b.mu.RUnlock()

			for _, h := range handlers {
				func(handler Handler) {
					defer func() { recover() }() //nolint:errcheck
					_ = handler(context.Background(), msg)
				}(h)
			}
		}
	}
}
