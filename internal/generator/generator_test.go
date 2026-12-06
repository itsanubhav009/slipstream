package generator

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestSameSeedSameStream(t *testing.T) {
	a, ta := Generate(DefaultConfig(42, 20), 600)
	b, tb := Generate(DefaultConfig(42, 20), 600)
	if len(a) != len(b) || len(ta) != len(tb) {
		t.Fatalf("lengths differ: %d/%d events, %d/%d truths", len(a), len(b), len(ta), len(tb))
	}
	for i := range a {
		if a[i].ArrivalMs != b[i].ArrivalMs || !proto.Equal(a[i].Event, b[i].Event) {
			t.Fatalf("emission %d differs", i)
		}
	}
	c, _ := Generate(DefaultConfig(43, 20), 600)
	if len(c) == len(a) && proto.Equal(c[0].Event, a[0].Event) {
		t.Fatal("a different seed should give a different stream")
	}
}

func TestInjectsTheFaultsItClaims(t *testing.T) {
	cfg := DefaultConfig(7, 50)
	em, _ := Generate(cfg, 1800)
	type k struct {
		dev string
		seq uint64
	}
	seen := map[k]int{}
	lastArrival := int64(0)
	late, veryLate := 0, 0
	for _, e := range em {
		seen[k{e.Event.DeviceId, e.Event.Seq}]++
		if e.ArrivalMs < lastArrival {
			t.Fatal("emissions must be ordered by arrival")
		}
		lastArrival = e.ArrivalMs
		delay := e.ArrivalMs - e.Event.EventTimeMs
		if delay > 60_000 {
			veryLate++
		} else if delay > 3_000 {
			late++
		}
	}
	taken := cfg.Vehicles * 1800
	dups, gaps := 0, 0
	for _, n := range seen {
		if n > 1 {
			dups++
		}
	}
	gaps = taken - len(seen)
	ratio := func(n int) float64 { return float64(n) / float64(taken) }
	if r := ratio(dups); r < 0.005 || r > 0.02 {
		t.Errorf("duplicate ratio %.4f, configured %.3f", r, cfg.DuplicateFraction)
	}
	if r := ratio(gaps); r < 0.002 || r > 0.01 {
		t.Errorf("gap ratio %.4f, configured %.3f", r, cfg.GapFraction)
	}
	if r := ratio(late); r < 0.01 || r > 0.03 {
		t.Errorf("late ratio %.4f, configured %.3f", r, cfg.LateFraction)
	}
	if veryLate == 0 {
		t.Error("no very late deliveries")
	}
}
