package memory_store

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
)

func newStore(max int) *RunStore {
	return &RunStore{
		Data:    map[ulid.ULID]RunData{},
		Order:   []ulid.ULID{},
		MaxRuns: max,
		Mu:      &sync.RWMutex{},
	}
}

func mustULID(t *testing.T, ms uint64) ulid.ULID {
	t.Helper()
	entropy := ulid.Monotonic(rand.New(rand.NewSource(int64(ms))), 0)
	id, err := ulid.New(ms, entropy)
	if err != nil {
		t.Fatalf("ulid.New: %v", err)
	}
	return id
}

func TestSetLocked_UnboundedWhenMaxRunsZero(t *testing.T) {
	s := newStore(0)
	for i := 0; i < 10; i++ {
		s.SetLocked(mustULID(t, uint64(time.Now().UnixMilli())+uint64(i)), RunData{})
	}
	if len(s.Data) != 10 {
		t.Fatalf("Data len = %d, want 10", len(s.Data))
	}
	if len(s.Order) != 10 {
		t.Fatalf("Order len = %d, want 10", len(s.Order))
	}
}

func TestSetLocked_EvictsOldestPastCap(t *testing.T) {
	const max = 3
	s := newStore(max)

	ids := make([]ulid.ULID, 0, 5)
	base := uint64(time.Now().UnixMilli())
	for i := 0; i < 5; i++ {
		id := mustULID(t, base+uint64(i))
		ids = append(ids, id)
		s.SetLocked(id, RunData{})
	}

	if got := len(s.Data); got != max {
		t.Fatalf("Data len = %d, want %d", got, max)
	}
	if got := len(s.Order); got != max {
		t.Fatalf("Order len = %d, want %d", got, max)
	}

	// First two should have been evicted.
	for i := 0; i < 2; i++ {
		if _, ok := s.Data[ids[i]]; ok {
			t.Fatalf("expected ids[%d] to be evicted", i)
		}
	}
	for i := 2; i < 5; i++ {
		if _, ok := s.Data[ids[i]]; !ok {
			t.Fatalf("expected ids[%d] to be retained", i)
		}
	}
}

func TestSetLocked_UpdateDoesNotDoubleCount(t *testing.T) {
	s := newStore(2)
	id := mustULID(t, uint64(time.Now().UnixMilli()))

	s.SetLocked(id, RunData{})
	s.SetLocked(id, RunData{}) // same id, should not append to Order

	if len(s.Order) != 1 {
		t.Fatalf("Order len = %d, want 1", len(s.Order))
	}
	if len(s.Data) != 1 {
		t.Fatalf("Data len = %d, want 1", len(s.Data))
	}
}
