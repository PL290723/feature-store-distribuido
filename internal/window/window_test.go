package window

import (
	"errors"
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

func at(min float64) time.Time { return t0.Add(time.Duration(min * float64(time.Minute))) }

func mustAdd(t *testing.T, s *Store, id string, ts time.Time, amount float64) Aggregates {
	t.Helper()
	agg, err := s.Add(id, ts, amount, time.Now())
	if err != nil {
		t.Fatalf("Add(%v): %v", ts, err)
	}
	return agg
}

func assertAgg(t *testing.T, got Aggregates, count int, sum float64) {
	t.Helper()
	if got.Count != count || math.Abs(got.Sum-sum) > 1e-9 {
		t.Fatalf("got count=%d sum=%v, want count=%d sum=%v", got.Count, got.Sum, count, sum)
	}
	if count > 0 && math.Abs(got.Avg-sum/float64(count)) > 1e-9 {
		t.Fatalf("avg=%v, want %v", got.Avg, sum/float64(count))
	}
}

func TestSlidingWindow(t *testing.T) {
	s := NewStore(15*time.Minute, 5*time.Minute)
	assertAgg(t, mustAdd(t, s, "u1", at(0), 10), 1, 10)
	assertAgg(t, mustAdd(t, s, "u1", at(5), 20), 2, 30)
	assertAgg(t, mustAdd(t, s, "u1", at(14), 30), 3, 60)
	assertAgg(t, mustAdd(t, s, "u1", at(15), 40), 3, 90)
	assertAgg(t, mustAdd(t, s, "u1", at(40), 5), 1, 5)
}

func TestEntitiesAreIndependent(t *testing.T) {
	s := NewStore(15*time.Minute, 0)
	mustAdd(t, s, "u1", at(0), 100)
	assertAgg(t, mustAdd(t, s, "u2", at(1), 1), 1, 1)
}

func TestLateEventWithinLateness(t *testing.T) {
	s := NewStore(15*time.Minute, 5*time.Minute)
	mustAdd(t, s, "u1", at(0), 10)
	mustAdd(t, s, "u1", at(10), 20)
	assertAgg(t, mustAdd(t, s, "u1", at(8), 5), 2, 15)
	assertAgg(t, mustAdd(t, s, "u1", at(12), 1), 4, 36)
}

func TestEventTooLate(t *testing.T) {
	s := NewStore(15*time.Minute, 5*time.Minute)
	mustAdd(t, s, "u1", at(30), 10)
	if _, err := s.Add("u1", at(24), 1, time.Now()); !errors.Is(err, ErrTooLate) {
		t.Fatalf("esperaba ErrTooLate, got %v", err)
	}
	assertAgg(t, mustAdd(t, s, "u1", at(25), 1), 1, 1)
}

func TestEvictionKeepsMemoryBounded(t *testing.T) {
	s := NewStore(15*time.Minute, 5*time.Minute)
	for i := 0; i < 1000; i++ {
		mustAdd(t, s, "u1", at(float64(i)), 1)
	}
	if n := len(s.entities["u1"].entries); n > 21 {
		t.Fatalf("se retuvieron %d entradas; esperaba <= 21 (ventana + tolerancia)", n)
	}
}

func TestSweep(t *testing.T) {
	s := NewStore(15*time.Minute, 0)
	now := time.Now()
	if _, err := s.Add("viejo", at(0), 1, now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add("nuevo", at(0), 1, now); err != nil {
		t.Fatal(err)
	}
	if removed := s.Sweep(now, time.Hour); removed != 1 || s.Len() != 1 {
		t.Fatalf("removed=%d len=%d", removed, s.Len())
	}
}
