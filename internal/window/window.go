package window

import (
	"errors"
	"sort"
	"time"
)

var ErrTooLate = errors.New("evento fuera de la tolerancia de retraso")

type Aggregates struct {
	Count int
	Sum   float64
	Avg   float64
}

type entry struct {
	ts     time.Time
	amount float64
}

type entityState struct {
	entries   []entry
	watermark time.Time
	lastSeen  time.Time
}

type Store struct {
	size     time.Duration
	lateness time.Duration
	entities map[string]*entityState
}

func NewStore(size, lateness time.Duration) *Store {
	return &Store{size: size, lateness: lateness, entities: make(map[string]*entityState)}
}

func (s *Store) Add(id string, ts time.Time, amount float64, now time.Time) (Aggregates, error) {
	st, ok := s.entities[id]
	if !ok {
		st = &entityState{}
		s.entities[id] = st
	}
	if !st.watermark.IsZero() && ts.Before(st.watermark.Add(-s.lateness)) {
		return Aggregates{}, ErrTooLate
	}
	st.lastSeen = now

	i := sort.Search(len(st.entries), func(i int) bool { return st.entries[i].ts.After(ts) })
	st.entries = append(st.entries, entry{})
	copy(st.entries[i+1:], st.entries[i:])
	st.entries[i] = entry{ts: ts, amount: amount}

	if ts.After(st.watermark) {
		st.watermark = ts
	}

	cutoff := st.watermark.Add(-s.size - s.lateness)
	drop := sort.Search(len(st.entries), func(i int) bool { return st.entries[i].ts.After(cutoff) })
	if drop > 0 {
		st.entries = append(st.entries[:0], st.entries[drop:]...)
	}

	lower := ts.Add(-s.size)
	var agg Aggregates
	for _, e := range st.entries {
		if e.ts.After(lower) && !e.ts.After(ts) {
			agg.Count++
			agg.Sum += e.amount
		}
	}
	if agg.Count > 0 {
		agg.Avg = agg.Sum / float64(agg.Count)
	}
	return agg, nil
}

func (s *Store) Sweep(now time.Time, idle time.Duration) int {
	removed := 0
	for id, st := range s.entities {
		if now.Sub(st.lastSeen) > idle {
			delete(s.entities, id)
			removed++
		}
	}
	return removed
}

func (s *Store) Len() int { return len(s.entities) }
