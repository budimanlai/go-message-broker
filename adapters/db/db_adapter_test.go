package db

import (
	"testing"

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
