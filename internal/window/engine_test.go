package window

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

const min = 60_000

func pt(ts int64, seq uint64, speed float64, off int64) Point {
	// Moves north 0.0001 degrees (about 11 m) per second, burns 0.01% fuel per second.
	return Point{TsMs: ts, Seq: seq, Lat: 12.97 + float64(ts/1000)*0.0001, Lon: 77.59, Speed: speed, Fuel: 80 - float64(ts/1000)*0.01, Offset: off}
}

func TestTumblingAggregateValues(t *testing.T) {
	e := NewEngine(DefaultConfig())
	// 60 readings in pane [0, 60s): 30 s idle, then 30 s at 36 km/h.
	for i := int64(0); i < 60; i++ {
		speed := 0.0
		if i >= 30 {
			speed = 36
		}
		if got := e.Add("v1", pt(i*1000, uint64(i), speed, i)); got != Accepted {
			t.Fatalf("event %d: %v", i, got)
		}
	}
	// Push the watermark past 60s + 30s lateness + 5s out-of-order allowance.
	e.Add("v2", pt(96_000, 0, 10, 60))
	var tumbling []Aggregate
	for _, a := range e.Advance() {
		if a.Window == "1m" {
			tumbling = append(tumbling, a)
		}
	}
	if len(tumbling) != 1 || tumbling[0].DeviceID != "v1" {
		t.Fatalf("want one 1m aggregate for v1, got %+v", tumbling)
	}
	a := tumbling[0]
	if a.Count != 60 || a.MaxSpeed != 36 || math.Abs(a.AvgSpeed-18) > 1e-9 {
		t.Errorf("count/max/avg = %d/%v/%v", a.Count, a.MaxSpeed, a.AvgSpeed)
	}
	// Idle: segments 0..29 have both ends below 1 km/h: 29 seconds.
	if a.IdleMs != 29_000 {
		t.Errorf("idle = %d ms, want 29000", a.IdleMs)
	}
	// 59 segments of 0.0001 degrees of latitude, about 11.12 m each.
	if want := 59 * Haversine(0, 0, 0.0001, 0); math.Abs(a.DistanceKm-want) > 1e-6 {
		t.Errorf("distance = %v km, want %v", a.DistanceKm, want)
	}
	// 0.59 percentage points over 59 s = 36 points per hour.
	if math.Abs(a.FuelBurnPctH-36) > 1e-6 {
		t.Errorf("fuel burn = %v %%/h, want 36", a.FuelBurnPctH)
	}
}

func TestLatenessBoundary(t *testing.T) {
	cfg := DefaultConfig()
	e := NewEngine(cfg)
	e.Add("v1", pt(10_000, 1, 5, 0))
	// Watermark = 90s - 5s = 85s. Pane [0,60s) closes at watermark >= 90s. Still open.
	e.Add("v1", pt(90_000, 2, 5, 1))
	if got := e.Add("v1", pt(20_000, 3, 5, 2)); got != Accepted {
		t.Fatalf("event inside allowed lateness: got %v, want Accepted", got)
	}
	// Watermark = 95s: pane [0,60s) is now closed.
	e.Add("v1", pt(100_000, 4, 5, 3))
	if got := e.Add("v1", pt(30_000, 5, 5, 4)); got != Late {
		t.Fatalf("event beyond allowed lateness: got %v, want Late", got)
	}
	aggs := e.Advance()
	if aggs[0].Start != 0 || aggs[0].Count != 2 {
		t.Fatalf("the late-but-allowed event must be in the window: %+v", aggs[0])
	}
}

func TestDuplicatesAreCountedOnce(t *testing.T) {
	e := NewEngine(DefaultConfig())
	if e.Add("v1", pt(1000, 7, 5, 0)) != Accepted || e.Add("v1", pt(1000, 7, 5, 1)) != Duplicate {
		t.Fatal("second copy of (device, ts, seq) must be a Duplicate")
	}
	if e.Add("v2", pt(1000, 7, 5, 2)) != Accepted {
		t.Fatal("same ts and seq on another device is a different reading")
	}
}

// stream builds a messy but deterministic partition: out-of-order delivery, duplicates,
// gaps, and occasional very late events.
type rec struct {
	device string
	p      Point
}

func stream(seed uint64, devices, seconds int) []rec {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	var out []rec
	for s := 0; s < seconds; s++ {
		for d := 0; d < devices; d++ {
			if r.Float64() < 0.03 { // gap: reading lost
				continue
			}
			ts := int64(s)*1000 + int64(d)*37
			speed := math.Max(0, 30+20*math.Sin(float64(s)/40+float64(d))+r.NormFloat64()*3)
			if r.Float64() < 0.1 {
				speed = 0
			}
			p := Point{TsMs: ts, Seq: uint64(s), Lat: 12.9 + float64(s)*0.0002 + float64(d)*0.01, Lon: 77.5 + r.Float64()*0.0001, Speed: speed, Fuel: 90 - float64(s)*0.005}
			out = append(out, rec{fmt.Sprintf("v%d", d), p})
			if r.Float64() < 0.02 { // duplicate delivery
				out = append(out, rec{fmt.Sprintf("v%d", d), p})
			}
		}
	}
	// Out-of-order: swap nearby records; occasionally move one far back (very late).
	for i := range out {
		j := i + r.IntN(8)
		if r.Float64() < 0.005 {
			j = i + 40 + r.IntN(200)
		}
		if j < len(out) {
			out[i], out[j] = out[j], out[i]
		}
	}
	for i := range out {
		out[i].p.Offset = int64(i)
	}
	return out
}

func key(a Aggregate) string { return fmt.Sprintf("%s/%s/%d", a.DeviceID, a.Window, a.Start) }

func run(e *Engine, recs []rec, batch int) (map[string]Aggregate, []int) {
	got := map[string]Aggregate{}
	var outcomes []int
	for i, r := range recs {
		outcomes = append(outcomes, int(e.Add(r.device, r.p)))
		if batch > 0 && (i+1)%batch == 0 {
			for _, a := range e.Advance() {
				got[key(a)] = a
			}
		}
	}
	for _, a := range e.Advance() {
		got[key(a)] = a
	}
	return got, outcomes
}

func TestSlidingWindowMatchesBruteForce(t *testing.T) {
	recs := stream(1, 4, 20*60)
	e := NewEngine(DefaultConfig())
	accepted := map[string][]Point{}
	aggs := map[string]Aggregate{}
	for _, r := range recs {
		if e.Add(r.device, r.p) == Accepted {
			accepted[r.device] = append(accepted[r.device], r.p)
		}
		for _, a := range e.Advance() {
			aggs[key(a)] = a
		}
	}
	checked := 0
	for _, a := range aggs {
		if a.Window != "5m" {
			continue
		}
		var in []Point
		for _, p := range accepted[a.DeviceID] {
			if p.TsMs >= a.Start && p.TsMs < a.End {
				in = append(in, p)
			}
		}
		want := Combine(a.DeviceID, "5m", a.Start, a.End, []Summary{summarize(a.Start, a.End, in, 0, 0)})
		if want.Count != a.Count || !close(want.AvgSpeed, a.AvgSpeed) || want.MaxSpeed != a.MaxSpeed ||
			want.IdleMs != a.IdleMs || !close(want.DistanceKm, a.DistanceKm) || !close(want.FuelBurnPctH, a.FuelBurnPctH) {
			t.Fatalf("pane-combined %+v\n      brute force %+v", a, want)
		}
		checked++
	}
	if checked < 50 {
		t.Fatalf("only %d sliding windows checked", checked)
	}
}

func close(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

func TestBatchingDoesNotChangeResults(t *testing.T) {
	recs := stream(2, 3, 15*60)
	base, baseOutcomes := run(NewEngine(DefaultConfig()), recs, 1)
	for _, b := range []int{0, 7, 100, 999} {
		got, outcomes := run(NewEngine(DefaultConfig()), recs, b)
		if fmt.Sprint(outcomes) != fmt.Sprint(baseOutcomes) || len(got) != len(base) {
			t.Fatalf("batch %d changed outcomes or window count", b)
		}
		for k, a := range base {
			if got[k] != a {
				t.Fatalf("batch %d: %s differs", b, k)
			}
		}
	}
}

// The core restart property (invariant I1): crash anywhere, restore the checkpoint,
// replay from its offset, and every window ends up exactly as in a run with no crash.
//
// The store is first-write-wins, like the rollups table (INSERT ... ON CONFLICT DO
// NOTHING). Replay can recompute a window that was already written from only the suffix
// of its events at or after the checkpoint; that partial value must be discarded. A window
// that was NOT yet written is always recomputed from complete state, which is what makes
// first-write-wins correct rather than lucky. The test checks both halves.
func TestCrashAndReplayFromCheckpointMatchesUninterruptedRun(t *testing.T) {
	recs := stream(3, 3, 15*60)
	want, wantOutcomes := run(NewEngine(DefaultConfig()), recs, 1)
	r := rand.New(rand.NewPCG(9, 9))
	for trial := 0; trial < 40; trial++ {
		crashAt := 1 + r.IntN(len(recs)-1)
		first := NewEngine(DefaultConfig())
		got := map[string]Aggregate{}
		for _, rc := range recs[:crashAt] {
			first.Add(rc.device, rc.p)
			for _, a := range first.Advance() {
				got[key(a)] = a // already written to the database before the crash
			}
		}
		off, mx := first.Checkpoint(int64(crashAt))
		if off > int64(crashAt) {
			t.Fatalf("checkpoint %d beyond processed offset %d", off, crashAt)
		}

		second := NewEngine(DefaultConfig())
		second.Restore(mx)
		replayed, outcomes := run(second, recs[off:], 1)
		for k, a := range replayed {
			if _, written := got[k]; written {
				continue // first write wins
			}
			if a != want[k] {
				t.Fatalf("trial %d: a window first written during replay is wrong: %s", trial, k)
			}
			got[k] = a
		}
		if len(got) != len(want) {
			t.Fatalf("trial %d (crash at %d, resume at %d): %d windows, want %d", trial, crashAt, off, len(got), len(want))
		}
		for k, a := range want {
			if got[k] != a {
				t.Fatalf("trial %d: %s = %+v, want %+v", trial, k, got[k], a)
			}
		}
		if fmt.Sprint(outcomes) != fmt.Sprint(wantOutcomes[off:]) {
			t.Fatalf("trial %d: replay made different late/duplicate decisions", trial)
		}
	}
}

func TestMemoryIsBoundedByOpenPanesNotStreamLength(t *testing.T) {
	e := NewEngine(DefaultConfig())
	peak := 0
	for i, r := range stream(4, 5, 60*60) { // one hour, 5 devices
		e.Add(r.device, r.p)
		if i%50 == 0 {
			e.Advance()
		}
		if h := e.HeldPoints(); h > peak {
			peak = h
		}
	}
	// Panes stay open for 1 minute + 30 s lateness + 5 s out-of-order: at most ~2.6
	// panes of ~60 points per device are held at once, however long the stream runs.
	if peak > 5*60*3 {
		t.Fatalf("held %d points at peak; state is growing with the stream", peak)
	}
}
