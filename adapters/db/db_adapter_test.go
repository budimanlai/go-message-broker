package db

import (
	"context"
	"testing"

	broker "github.com/budimanlai/go-message-broker"

	"gorm.io/gorm"
)

func TestDB_SharedReturnsSameInstance(t *testing.T) {
	inst := &gorm.DB{}
	b, err := NewDBAdapter(map[string]interface{}{"db_instance": inst})
	if err != nil {
		t.Fatal(err)
	}
	if got := b.(*DBAdapter).DB(); got != inst {
		t.Errorf("DB() = %p, want shared %p", got, inst)
	}
}

func TestDB_NonSharedBeforeConnectIsNil(t *testing.T) {
	b, err := NewDBAdapter(map[string]interface{}{"driver": "mysql", "dsn": "user:pass@/db"})
	if err != nil {
		t.Fatal(err)
	}
	if b.(*DBAdapter).DB() != nil {
		t.Error("DB() before Connect should be nil")
	}
}

func TestPublishSubscribe_BeforeConnectReturnsError(t *testing.T) {
	b, _ := NewDBAdapter(map[string]interface{}{"driver": "mysql", "dsn": "user:pass@/db"})
	if err := b.Publish(context.Background(), "t", broker.Message{}); err == nil {
		t.Error("Publish before Connect should return an error, not panic")
	}
	if err := b.Subscribe(context.Background(), "t", nil); err == nil {
		t.Error("Subscribe before Connect should return an error, not panic")
	}
}
