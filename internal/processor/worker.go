// Package processor turns a Kafka partition of telemetry into windowed aggregates, alerts,
// hot state and searchable history.
//
// Delivery contract: every record is read at least once. The aggregates are nevertheless
// exactly-once, because (1) the checkpoint (partition offset + watermark) is written to
// Postgres in the same transaction as the aggregates it covers, (2) replay from a
// checkpoint is deterministic, and (3) closed windows are first-write-wins. The other
// sinks (Redis, OpenSearch, alert and side-output topics) are written before the
// checkpoint and are idempotent by key, so a replay re-applies them harmlessly.
package processor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/anomaly"
	"github.com/itsanubhav009/slipstream/internal/window"
)

// Record is the part of a Kafka record the worker needs. Timestamp is the record's broker
// or producer timestamp: the processor never reads the wall clock to make a decision, so
// replaying a record makes the same decision as the first time.
type Record struct {
	Partition   int32
	Offset      int64
	TimestampMs int64
	Value       []byte
	// SentAtNs is the producer's wall clock from the optional "sent-at-ns" header, used only
	// to measure end-to-end latency in load tests. It never influences processing.
	SentAtNs int64
}

type Checkpoint struct {
	Partition    int32
	NextOffset   int64
	MaxEventTime int64
}

// Rejected is a record sent to a side output instead of being aggregated.
type Rejected struct {
	Record Record
	Reason string // "late", or the validation failure
}

// Sinks are where results go. Commit is the only transactional one.
type Sinks interface {
	WriteHistory(ctx context.Context, events []*pb.TelemetryEvent) error
	UpdateHotState(ctx context.Context, events []*pb.TelemetryEvent) error
	PublishAlerts(ctx context.Context, alerts []*pb.Alert) error
	PublishRejected(ctx context.Context, rejected []Rejected) error
	// Commit writes closed windows and the checkpoint atomically.
	Commit(ctx context.Context, aggs []window.Aggregate, ckpt Checkpoint) error
}

// Stats are what one batch did, for metrics.
type Stats struct {
	Accepted, Duplicates, Late, Invalid int
	Alerts                              []*pb.Alert
	Aggregates                          []window.Aggregate
	Checkpointed                        bool
}

type WorkerConfig struct {
	Window          window.Config
	Anomaly         anomaly.Config
	MaxFutureSkewMs int64         // readings dated this far after their record timestamp are rejected
	CheckpointEvery time.Duration // checkpoint at least this often even when no window closed
}

func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		Window:          window.DefaultConfig(),
		Anomaly:         anomaly.DefaultConfig(anomaly.Fence{Lat: 12.9716, Lon: 77.5946, RadiusKm: 12}),
		MaxFutureSkewMs: 60_000,
		CheckpointEvery: 5 * time.Second,
	}
}

// Worker owns one partition: its window engine and its anomaly detector. Exactly one
// goroutine calls Handle, so the worker holds no locks.
type Worker struct {
	pending        outputs // produced but not yet written to every sink
	cfg            WorkerConfig
	partition      int32
	engine         *window.Engine
	detector       *anomaly.Detector
	sinks          Sinks
	nextOffset     int64
	lastCheckpoint time.Time
	now            func() time.Time // only decides WHEN to checkpoint, never WHAT
}

// NewWorker starts a partition at a checkpoint (nil for a partition never seen before).
func NewWorker(cfg WorkerConfig, partition int32, ckpt *Checkpoint, sinks Sinks) *Worker {
	w := &Worker{
		cfg: cfg, partition: partition, engine: window.NewEngine(cfg.Window),
		detector: anomaly.New(cfg.Anomaly), sinks: sinks, now: time.Now,
	}
	if ckpt != nil {
		w.engine.Restore(ckpt.MaxEventTime)
		w.nextOffset = ckpt.NextOffset
	}
	w.lastCheckpoint = w.now()
	return w
}

// outputs survive a failed flush. Records are added to the engine once; their results wait
// here until every sink has accepted them, so retrying after a sink failure re-sends the
// same outputs instead of losing them.
type outputs struct {
	accepted []*pb.TelemetryEvent
	alerts   []*pb.Alert
	rejected []Rejected
	aggs     []window.Aggregate
}

// StartOffset is where the consumer must begin reading this partition.
func (w *Worker) StartOffset() int64 { return w.nextOffset }

func (w *Worker) HeldPoints() int { return w.engine.HeldPoints() }

// ErrInvalid wraps validation failures.
var ErrInvalid = errors.New("invalid reading")

// Validate rejects readings that would corrupt aggregates or the watermark. A clock far in
// the future is the dangerous one: it would push the watermark ahead and close every
// window early, turning every honest reading into a late one.
func Validate(ev *pb.TelemetryEvent, recordTsMs, maxFutureSkewMs int64) error {
	switch {
	case ev.DeviceId == "":
		return fmt.Errorf("%w: empty device_id", ErrInvalid)
	case ev.EventTimeMs <= 0:
		return fmt.Errorf("%w: event_time_ms %d", ErrInvalid, ev.EventTimeMs)
	case ev.EventTimeMs > recordTsMs+maxFutureSkewMs:
		return fmt.Errorf("%w: event time %d ms ahead of record time", ErrInvalid, ev.EventTimeMs-recordTsMs)
	case math.IsNaN(ev.Lat) || ev.Lat < -90 || ev.Lat > 90 || math.IsNaN(ev.Lon) || ev.Lon < -180 || ev.Lon > 180:
		return fmt.Errorf("%w: position %v,%v", ErrInvalid, ev.Lat, ev.Lon)
	case math.IsNaN(ev.SpeedKmh) || ev.SpeedKmh < 0 || ev.SpeedKmh > 400:
		return fmt.Errorf("%w: speed %v", ErrInvalid, ev.SpeedKmh)
	case math.IsNaN(ev.FuelPct) || ev.FuelPct < 0 || ev.FuelPct > 100:
		return fmt.Errorf("%w: fuel %v", ErrInvalid, ev.FuelPct)
	}
	return nil
}

// Handle processes one batch of records from this partition, in offset order, then writes
// the results. If a sink fails, call Handle again with the same batch: records already
// processed are skipped by offset, and the unwritten results are retried.
func (w *Worker) Handle(ctx context.Context, recs []Record) (Stats, error) {
	var st Stats
	for _, r := range recs {
		if r.Offset < w.nextOffset {
			continue // already processed: Kafka may redeliver after a rebalance, or this is a retry
		}
		w.nextOffset = r.Offset + 1
		ev := &pb.TelemetryEvent{}
		if err := proto.Unmarshal(r.Value, ev); err != nil {
			st.Invalid++
			w.pending.rejected = append(w.pending.rejected, Rejected{r, "undecodable: " + err.Error()})
			continue
		}
		if err := Validate(ev, r.TimestampMs, w.cfg.MaxFutureSkewMs); err != nil {
			st.Invalid++
			w.pending.rejected = append(w.pending.rejected, Rejected{r, err.Error()})
			continue
		}
		switch w.engine.Add(ev.DeviceId, window.Point{
			TsMs: ev.EventTimeMs, Seq: ev.Seq, Lat: ev.Lat, Lon: ev.Lon, Speed: ev.SpeedKmh, Fuel: ev.FuelPct, Offset: r.Offset,
		}) {
		case window.Accepted:
			st.Accepted++
			w.pending.accepted = append(w.pending.accepted, ev)
			alerts := w.detector.Observe(ev)
			st.Alerts = append(st.Alerts, alerts...)
			w.pending.alerts = append(w.pending.alerts, alerts...)
		case window.Duplicate:
			st.Duplicates++
		case window.Late:
			st.Late++
			w.pending.rejected = append(w.pending.rejected, Rejected{r, "late"})
		}
	}
	st.Aggregates = w.engine.Advance()
	w.pending.aggs = append(w.pending.aggs, st.Aggregates...)

	// Idempotent sinks first. If the process dies after these but before the commit, the
	// replay rewrites the same keys with the same values. Each list is cleared as soon as
	// its sink accepts it, so a retry does not resend what already succeeded.
	p := &w.pending
	if err := w.sinks.WriteHistory(ctx, p.accepted); err != nil {
		return st, fmt.Errorf("history: %w", err)
	}
	if err := w.sinks.UpdateHotState(ctx, p.accepted); err != nil {
		return st, fmt.Errorf("hot state: %w", err)
	}
	p.accepted = nil
	if err := w.sinks.PublishAlerts(ctx, p.alerts); err != nil {
		return st, fmt.Errorf("alerts: %w", err)
	}
	p.alerts = nil
	if err := w.sinks.PublishRejected(ctx, p.rejected); err != nil {
		return st, fmt.Errorf("side output: %w", err)
	}
	p.rejected = nil
	if len(p.aggs) > 0 || w.now().Sub(w.lastCheckpoint) >= w.cfg.CheckpointEvery {
		if err := w.checkpoint(ctx, p.aggs); err != nil {
			return st, err
		}
		p.aggs = nil
		st.Checkpointed = true
	}
	return st, nil
}

func (w *Worker) checkpoint(ctx context.Context, aggs []window.Aggregate) error {
	off, mx := w.engine.Checkpoint(w.nextOffset)
	if err := w.sinks.Commit(ctx, aggs, Checkpoint{Partition: w.partition, NextOffset: off, MaxEventTime: mx}); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	w.lastCheckpoint = w.now()
	return nil
}

// Drain is called on graceful shutdown or partition revocation: close whatever the
// watermark allows and checkpoint. Open windows are not lost; they are re-read from the
// checkpoint by whoever owns the partition next.
func (w *Worker) Drain(ctx context.Context) (heldPoints int, err error) {
	if len(w.pending.accepted)+len(w.pending.alerts)+len(w.pending.rejected) > 0 {
		// A flush is still failing; checkpointing now would skip those outputs on restart.
		return w.engine.HeldPoints(), errors.New("unflushed outputs; not checkpointing")
	}
	w.pending.aggs = append(w.pending.aggs, w.engine.Advance()...)
	if err := w.checkpoint(ctx, w.pending.aggs); err != nil {
		return w.engine.HeldPoints(), err
	}
	w.pending.aggs = nil
	return w.engine.HeldPoints(), nil
}
