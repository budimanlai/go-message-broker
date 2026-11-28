package gomessagebroker

import (
	"sync"
	"testing"

	"github.com/google/uuid"
)

func TestNewMessage_IDIsUUIDv7(t *testing.T) {
	m := NewMessage("t", []byte("p"))
	id, err := uuid.Parse(m.ID)
	if err != nil {
		t.Fatalf("ID %q is not a UUID: %v", m.ID, err)
	}
	if id.Version() != 7 {
		t.Errorf("UUID version = %d, want 7", id.Version())
	}
	sec, nsec := id.Time().UnixTime()
	if diff := m.Timestamp.Unix() - sec; diff < -1 || diff > 1 {
		t.Errorf("UUID time %d.%d far from Timestamp %v", sec, nsec, m.Timestamp)
	}
	if m.Topic != "t" || string(m.Payload) != "p" || m.Headers == nil {
		t.Errorf("unexpected message: %+v", m)
	}
}

func TestNewMessage_IDsUniqueAndOrderedUnderConcurrency(t *testing.T) {
	const goroutines, perG = 16, 2000
	var mu sync.Mutex
	seen := make(map[string]bool, goroutines*perG)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids := make([]string, perG)
			for i := range ids {
				ids[i] = NewMessage("t", nil).ID
			}
			for i := 1; i < len(ids); i++ {
				if ids[i] <= ids[i-1] {
					t.Errorf("IDs not increasing within a goroutine: %s then %s", ids[i-1], ids[i])
					return
				}
			}
			mu.Lock()
			for _, id := range ids {
				if seen[id] {
					t.Errorf("duplicate ID %s", id)
				}
				seen[id] = true
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
}
