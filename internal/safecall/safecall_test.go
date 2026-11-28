package safecall

import (
	"context"
	"errors"
	"strings"
	"testing"

	broker "github.com/budimanlai/go-message-broker"
)

func TestHandle_PanicBecomesError(t *testing.T) {
	err := Handle(context.Background(), func(context.Context, broker.Message) error {
		var m map[string]int
		m["x"] = 1 // nil map write panics
		return nil
	}, broker.Message{Topic: "t"})
	if err == nil || !strings.Contains(err.Error(), "handler panic") {
		t.Fatalf("err = %v, want handler panic error", err)
	}
}

func TestHandle_PassesThroughResult(t *testing.T) {
	want := errors.New("boom")
	if err := Handle(context.Background(), func(context.Context, broker.Message) error { return want }, broker.Message{}); err != want {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if err := Handle(context.Background(), func(context.Context, broker.Message) error { return nil }, broker.Message{}); err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
}
