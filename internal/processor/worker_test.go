package processor

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/window"
)

func TestValidate(t *testing.T) {
	ok := &pb.TelemetryEvent{DeviceId: "v", EventTimeMs: 1000, Lat: 12, Lon: 77, SpeedKmh: 40, FuelPct: 50}
	if err := Validate(ok, 1000, 60_000); err != nil {
		t.Fatalf("valid reading rejected: %v", err)
	}
	cases := map[string]func(e *pb.TelemetryEvent){
		"no device":       func(e *pb.TelemetryEvent) { e.DeviceId = "" },
		"zero time":       func(e *pb.TelemetryEvent) { e.EventTimeMs = 0 },
		"clock in future": func(e *pb.TelemetryEvent) { e.EventTimeMs = 1000 + 61_000 },
		"latitude":        func(e *pb.TelemetryEvent) { e.Lat = 91 },
		"negative speed":  func(e *pb.TelemetryEvent) { e.SpeedKmh = -1 },
		"fuel over 100":   func(e *pb.TelemetryEvent) { e.FuelPct = 101 },
	}
	for name, mutate := range cases {
		e := proto.Clone(ok).(*pb.TelemetryEvent)
		mutate(e)
		if err := Validate(e, 1000, 60_000); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

type recorder struct {
	rejected []Rejected
	commits  int
	failAt   string
}

func (r *recorder) WriteHistory(context.Context, []*pb.TelemetryEvent) error {
	if r.failAt == "history" {
		return errors.New("opensearch down")
	}
	return nil
}
func (r *recorder) UpdateHotState(context.Context, []*pb.TelemetryEvent) error { return nil }
func (r *recorder) PublishAlerts(context.Context, []*pb.Alert) error           { return nil }
func (r *recorder) PublishRejected(_ context.Context, rs []Rejected) error {
	r.rejected = append(r.rejected, rs...)
	return nil
}
func (r *recorder) Commit(context.Context, []window.Aggregate, Checkpoint) error {
	r.commits++
	return nil
}

func rec(off int64, recordTs int64, e *pb.TelemetryEvent) Record {
	v, _ := proto.Marshal(e)
	return Record{Offset: off, TimestampMs: recordTs, Value: v}
}

func reading(ts int64, seq uint64) *pb.TelemetryEvent {
	return &pb.TelemetryEvent{DeviceId: "v", Seq: seq, EventTimeMs: ts, Lat: 12, Lon: 77, SpeedKmh: 30, FuelPct: 50}
}

func TestHandleRoutesEveryRecordSomewhere(t *testing.T) {
	r := &recorder{}
	w := NewWorker(DefaultWorkerConfig(), 0, nil, r)
	st, err := w.Handle(context.Background(), []Record{
		rec(0, 10_000, reading(10_000, 1)),
		{Offset: 1, TimestampMs: 10_000, Value: []byte{0xff, 0xff}}, // undecodable
		rec(2, 10_000, reading(10_000+3_600_000, 2)),                // clock an hour ahead
		rec(3, 200_000, reading(200_000, 3)),
		rec(4, 200_000, reading(5_000, 4)),   // pane [0, 60s) closed long ago: late
		rec(5, 200_000, reading(200_000, 3)), // duplicate of offset 3
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.Accepted != 2 || st.Invalid != 2 || st.Late != 1 || st.Duplicates != 1 {
		t.Fatalf("stats %+v", st)
	}
	reasons := map[string]int{}
	for _, x := range r.rejected {
		if x.Reason == "late" {
			reasons["late"]++
		} else {
			reasons["invalid"]++
		}
	}
	if reasons["late"] != 1 || reasons["invalid"] != 2 {
		t.Fatalf("side outputs %v: nothing may be dropped silently", reasons)
	}
}

func TestRedeliveredOffsetsAreSkipped(t *testing.T) {
	w := NewWorker(DefaultWorkerConfig(), 0, &Checkpoint{NextOffset: 10, MaxEventTime: window.NoEventTime}, &recorder{})
	st, _ := w.Handle(context.Background(), []Record{rec(9, 1000, reading(1000, 1)), rec(10, 1000, reading(1000, 2))})
	if st.Accepted != 1 {
		t.Fatalf("accepted %d: offset 9 is before the checkpoint and was already processed", st.Accepted)
	}
}

func TestSinkFailureDoesNotCheckpoint(t *testing.T) {
	r := &recorder{failAt: "history"}
	cfg := DefaultWorkerConfig()
	cfg.CheckpointEvery = 0
	w := NewWorker(cfg, 0, nil, r)
	if _, err := w.Handle(context.Background(), []Record{rec(0, 1000, reading(1000, 1))}); err == nil {
		t.Fatal("expected the history failure to surface")
	}
	if r.commits != 0 {
		t.Fatal("checkpoint advanced past records whose history write failed")
	}
	// The sink recovers; the consumer retries the same batch. The reading must be written
	// now, not skipped because its offset was already processed.
	r.failAt = ""
	h := &historyCounter{recorder: r}
	w.sinks = h
	if _, err := w.Handle(context.Background(), []Record{rec(0, 1000, reading(1000, 1))}); err != nil {
		t.Fatal(err)
	}
	if h.written != 1 || r.commits != 1 {
		t.Fatalf("after retry: %d readings written, %d commits; want 1 and 1", h.written, r.commits)
	}
}

type historyCounter struct {
	*recorder
	written int
}

func (h *historyCounter) WriteHistory(_ context.Context, evs []*pb.TelemetryEvent) error {
	h.written += len(evs)
	return nil
}
