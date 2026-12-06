package sink_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/generator"
	"github.com/itsanubhav009/slipstream/internal/processor"
	"github.com/itsanubhav009/slipstream/internal/sink"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = "postgres://localhost:5432/slipstream_test"
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	pg := &sink.Postgres{Pool: pool, Group: "g", Topic: "telemetry"}
	if err := pg.Migrate(context.Background()); err != nil {
		t.Fatalf("migrate (is Postgres running? set DATABASE_URL): %v", err)
	}
	return pool
}

func reset(t *testing.T, pool *pgxpool.Pool) {
	if _, err := pool.Exec(context.Background(), "TRUNCATE rollups, consumer_checkpoints"); err != nil {
		t.Fatal(err)
	}
}

// sideEffects stands in for Redis, OpenSearch and Kafka. They are idempotent by key, so a
// set keyed the same way is a faithful model of what a replay does to them.
type sideEffects struct {
	*sink.Postgres
	mu       sync.Mutex
	history  map[string]bool
	alerts   map[string]bool
	late     int
	rejected int
}

func newSide(pg *sink.Postgres) *sideEffects {
	return &sideEffects{Postgres: pg, history: map[string]bool{}, alerts: map[string]bool{}}
}
func (s *sideEffects) WriteHistory(_ context.Context, evs []*pb.TelemetryEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range evs {
		s.history[sink.DocID(e)] = true
	}
	return nil
}
func (s *sideEffects) UpdateHotState(context.Context, []*pb.TelemetryEvent) error { return nil }
func (s *sideEffects) PublishAlerts(_ context.Context, as []*pb.Alert) error {
	for _, a := range as {
		s.alerts[a.Id] = true
	}
	return nil
}
func (s *sideEffects) PublishRejected(_ context.Context, rs []processor.Rejected) error {
	for _, r := range rs {
		if r.Reason == "late" {
			s.late++
		} else {
			s.rejected++
		}
	}
	return nil
}

func records(t *testing.T, vehicles, seconds int) []processor.Record {
	em, _ := generator.Generate(generator.DefaultConfig(11, vehicles), seconds)
	recs := make([]processor.Record, len(em))
	for i, e := range em {
		v, err := proto.Marshal(e.Event)
		if err != nil {
			t.Fatal(err)
		}
		recs[i] = processor.Record{Partition: 0, Offset: int64(i), TimestampMs: e.ArrivalMs, Value: v}
	}
	return recs
}

func snapshot(t *testing.T, pool *pgxpool.Pool) map[string]string {
	rows, err := pool.Query(context.Background(),
		`SELECT device_id, window_name, window_start_ms, window_end_ms, readings, avg_speed_kmh, max_speed_kmh, idle_ms, distance_km, fuel_burn_pct_per_hour FROM rollups`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		out[fmt.Sprint(vals[:3])] = fmt.Sprint(vals[3:])
	}
	return out
}

// I1: crashes at random points, each followed by a restart from the Postgres checkpoint,
// leave the rollups table identical to a run that never crashed: nothing double-counted,
// nothing missing.
func TestCrashRestartGivesIdenticalRollups(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	recs := records(t, 20, 20*60)
	cfg := processor.DefaultWorkerConfig()
	const batch = 300

	reset(t, pool)
	pg := &sink.Postgres{Pool: pool, Group: "g", Topic: "telemetry"}
	clean := newSide(pg)
	w := processor.NewWorker(cfg, 0, nil, clean)
	for i := 0; i < len(recs); i += batch {
		if _, err := w.Handle(ctx, recs[i:min(i+batch, len(recs))]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	want := snapshot(t, pool)
	if len(want) < 500 {
		t.Fatalf("only %d windows: the stream is too small to prove anything", len(want))
	}

	r := rand.New(rand.NewPCG(5, 5))
	for trial := 0; trial < 3; trial++ {
		reset(t, pool)
		side := newSide(pg)
		crashes := 0
		var worker *processor.Worker
		next := int64(0)
		for next < int64(len(recs)) {
			if worker == nil {
				ckpt, err := pg.LoadCheckpoint(ctx, 0)
				if err != nil {
					t.Fatal(err)
				}
				worker = processor.NewWorker(cfg, 0, ckpt, side)
				next = worker.StartOffset()
			}
			end := min(next+int64(batch), int64(len(recs)))
			if _, err := worker.Handle(ctx, recs[next:end]); err != nil {
				t.Fatal(err)
			}
			next = end
			if crashes < 4 && r.Float64() < 0.08 {
				worker = nil // crash: in-memory state gone, nothing drained
				crashes++
			}
		}
		if worker == nil {
			ckpt, _ := pg.LoadCheckpoint(ctx, 0)
			worker = processor.NewWorker(cfg, 0, ckpt, side)
			if _, err := worker.Handle(ctx, recs[worker.StartOffset():]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := worker.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		got := snapshot(t, pool)
		if crashes == 0 {
			t.Fatalf("trial %d crashed 0 times", trial)
		}
		if len(got) != len(want) {
			t.Fatalf("trial %d (%d crashes): %d windows, want %d", trial, crashes, len(got), len(want))
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("trial %d: window %s = %s, want %s", trial, k, got[k], v)
			}
		}
		// Idempotent history converges to the same set of documents.
		if len(side.history) != len(clean.history) {
			t.Fatalf("trial %d: history %d docs, want %d", trial, len(side.history), len(clean.history))
		}
		// Alerts are NOT asserted equal: the detector's rolling baselines are not part of the
		// checkpoint, so after a restart they warm up again and can miss or add alerts near
		// the restart point. That is a documented limitation (docs/INTERVIEW.md), not luck.
		t.Logf("trial %d: %d crashes, %d windows identical, %d history docs, alerts %d (uninterrupted run: %d)",
			trial, crashes, len(got), len(side.history), len(side.alerts), len(clean.alerts))
	}
	if clean.late == 0 || clean.rejected != 0 {
		t.Fatalf("late=%d rejected=%d: expected late readings and no invalid ones from the generator", clean.late, clean.rejected)
	}
}

func TestCheckpointNeverMovesBackwards(t *testing.T) {
	pool := testPool(t)
	reset(t, pool)
	ctx := context.Background()
	pg := &sink.Postgres{Pool: pool, Group: "g", Topic: "telemetry"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(pg.Commit(ctx, nil, processor.Checkpoint{Partition: 3, NextOffset: 100, MaxEventTime: 5}))
	must(pg.Commit(ctx, nil, processor.Checkpoint{Partition: 3, NextOffset: 40, MaxEventTime: 2})) // a former owner, behind
	c, err := pg.LoadCheckpoint(ctx, 3)
	must(err)
	if c.NextOffset != 100 || c.MaxEventTime != 5 {
		t.Fatalf("checkpoint went backwards: %+v", c)
	}
}
