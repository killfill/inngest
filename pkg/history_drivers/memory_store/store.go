package memory_store

import (
	"sync"

	"github.com/inngest/inngest/pkg/execution/history"
	"github.com/inngest/inngest/pkg/history_reader"
	"github.com/oklog/ulid/v2"
)

var (
	Singleton = &RunStore{
		Data:  map[ulid.ULID]RunData{},
		Order: []ulid.ULID{},
		Mu:    &sync.RWMutex{},
	}
)

type RunData struct {
	Run     history_reader.Run
	History []history.History
}

// RunStore is the in-memory mirror of run history used by the dev/start
// server's GraphQL `runs` query. Insertion order is tracked in Order so
// that, when MaxRuns > 0, the oldest entries can be evicted once the
// store grows past the cap. A non-positive MaxRuns disables eviction
// (the historical, unbounded behavior).
type RunStore struct {
	Data    map[ulid.ULID]RunData
	Order   []ulid.ULID
	MaxRuns int
	Mu      *sync.RWMutex
}

// SetLocked inserts or updates a run and enforces the MaxRuns cap by
// dropping the oldest entries when the store has grown past it. The
// caller must already hold s.Mu for writing.
func (s *RunStore) SetLocked(id ulid.ULID, data RunData) {
	if _, exists := s.Data[id]; !exists {
		s.Order = append(s.Order, id)
	}
	s.Data[id] = data

	if s.MaxRuns <= 0 || len(s.Order) <= s.MaxRuns {
		return
	}

	over := len(s.Order) - s.MaxRuns
	for i := 0; i < over; i++ {
		delete(s.Data, s.Order[i])
	}
	s.Order = s.Order[over:]

	// Avoid pinning an ever-growing backing array as evictions reslice
	// the head off; compact when the array has drifted noticeably past
	// the live window.
	if cap(s.Order) > 2*s.MaxRuns+16 {
		fresh := make([]ulid.ULID, len(s.Order))
		copy(fresh, s.Order)
		s.Order = fresh
	}
}
