package gomessagebroker

import (
	"time"

	"github.com/google/uuid"
)

type Message struct {
	ID        string
	Topic     string
	Payload   []byte
	Headers   map[string]string
	Timestamp time.Time
}

// NewMessage creates a new message with basic metadata.
// ID is a UUID v7: globally unique and time-ordered (its first 48 bits are
// the Unix timestamp in milliseconds), so IDs sort by creation time.
func NewMessage(topic string, payload []byte) Message {
	now := time.Now()
	return Message{
		ID:        newID(),
		Topic:     topic,
		Payload:   payload,
		Headers:   make(map[string]string),
		Timestamp: now,
	}
}

// newID returns a UUID v7 string, falling back to a random v4 UUID in the
// (practically impossible) case the system random source fails.
func newID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
