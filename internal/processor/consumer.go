package processor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsanubhav009/slipstream/internal/metrics"
)

// CheckpointStore loads where each partition resumes. Postgres implements it.
type CheckpointStore interface {
	LoadCheckpoint(ctx context.Context, partition int32) (*Checkpoint, error)
}

type ConsumerConfig struct {
	Brokers []string
	Topic   string
	Group   string
	// Bounded buffering: at most this many fetched batches wait for each partition worker.
	// When a worker falls behind, the poll loop blocks on its channel, stops fetching, and
	// consumer lag grows in Kafka instead of memory growing in the process.
	QueueDepth     int
	FetchMaxBytes  int32
	PollMaxRecords int
	Worker         WorkerConfig
}

func DefaultConsumerConfig(brokers []string) ConsumerConfig {
	return ConsumerConfig{
		Brokers: brokers, Topic: "telemetry", Group: "slipstream-processor",
		QueueDepth: 2, FetchMaxBytes: 8 << 20, PollMaxRecords: 5_000, Worker: DefaultWorkerConfig(),
	}
}

type partitionRunner struct {
	worker *Worker
	in     chan []Record // closed by the poll loop owner; drained by run()
	done   chan struct{} // closed by run() when it returns
	stop   context.CancelFunc
	drain  bool // checkpoint on exit (revoked or shutdown) rather than abandon (lost)
}

// Consumer owns one Kafka group member and one goroutine per assigned partition.
type Consumer struct {
	cfg     ConsumerConfig
	sinks   Sinks
	store   CheckpointStore
	m       *metrics.Processor
	log     *slog.Logger
	client  *kgo.Client
	mu      sync.Mutex // guards runners; rebalance callbacks run on franz-go goroutines
	runners map[int32]*partitionRunner
}

func NewConsumer(cfg ConsumerConfig, sinks Sinks, store CheckpointStore, m *metrics.Processor, log *slog.Logger) (*Consumer, error) {
	c := &Consumer{cfg: cfg, sinks: sinks, store: store, m: m, log: log, runners: map[int32]*partitionRunner{}}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		// Rebalances wait until the poll loop has handed the current batch to the workers.
		kgo.BlockRebalanceOnPoll(),
		kgo.MaxConcurrentFetches(1),
		kgo.FetchMaxBytes(cfg.FetchMaxBytes),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) { c.release(ctx, m[cfg.Topic], true) }),
		kgo.OnPartitionsLost(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) { c.release(ctx, m[cfg.Topic], false) }),
		// Postgres, not the Kafka group offset, decides where a partition resumes.
		kgo.AdjustFetchOffsetsFn(c.adjustOffsets),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, err
	}
	c.client = cl
	return c, nil
}

func (c *Consumer) adjustOffsets(_ context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for p := range offsets[c.cfg.Topic] {
		if r := c.runners[p]; r != nil {
			offsets[c.cfg.Topic][p] = kgo.NewOffset().At(r.worker.StartOffset())
		}
	}
	return offsets, nil
}

func (c *Consumer) assigned(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
	for _, p := range m[c.cfg.Topic] {
		var ckpt *Checkpoint
		var err error
		for attempt := 0; ; attempt++ {
			if ckpt, err = c.store.LoadCheckpoint(ctx, p); err == nil || ctx.Err() != nil {
				break
			}
			c.log.Error("load checkpoint failed; retrying", "partition", p, "err", err)
			time.Sleep(min(time.Duration(attempt+1)*time.Second, 10*time.Second))
		}
		if err != nil {
			return
		}
		rctx, cancel := context.WithCancel(context.Background())
		r := &partitionRunner{
			worker: NewWorker(c.cfg.Worker, p, ckpt, c.sinks),
			in:     make(chan []Record, c.cfg.QueueDepth),
			done:   make(chan struct{}),
			stop:   cancel,
			drain:  true,
		}
		c.mu.Lock()
		c.runners[p] = r
		c.mu.Unlock()
		go c.run(rctx, p, r)
		c.log.Info("partition assigned", "partition", p, "start_offset", r.worker.StartOffset())
	}
	c.m.AssignedWorkers.Set(float64(c.count()))
}

func (c *Consumer) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.runners)
}

// release stops partition workers. Revoked (or shutting down): let the worker finish its
// queue and checkpoint. Lost (the group already gave the partition away): stop at once
// and write nothing more; the new owner resumes from the last checkpoint.
func (c *Consumer) release(_ context.Context, parts []int32, drain bool) {
	c.mu.Lock()
	var stopping []*partitionRunner
	for _, p := range parts {
		if r := c.runners[p]; r != nil {
			delete(c.runners, p)
			r.drain = drain
			if !drain {
				r.stop()
			}
			close(r.in)
			stopping = append(stopping, r)
			c.m.ConsumerLag.DeleteLabelValues(strconv.Itoa(int(p)))
			c.m.HeldPoints.DeleteLabelValues(strconv.Itoa(int(p)))
		}
	}
	c.mu.Unlock()
	for _, r := range stopping {
		<-r.done
	}
	c.m.AssignedWorkers.Set(float64(c.count()))
}

func (c *Consumer) run(ctx context.Context, p int32, r *partitionRunner) {
	defer close(r.done)
	label := strconv.Itoa(int(p))
	for batch := range r.in {
		for attempt := 0; ; attempt++ {
			if ctx.Err() != nil {
				return
			}
			start := time.Now()
			st, err := r.worker.Handle(ctx, batch)
			if err == nil {
				c.observe(label, st, time.Since(start))
				// End-to-end: from produce to this batch's outputs being durable.
				now := time.Now().UnixNano()
				for _, rec := range batch {
					if rec.SentAtNs > 0 {
						c.m.EndToEnd.Observe(float64(now-rec.SentAtNs) / 1e9)
					}
				}
				break
			}
			// A sink failed partway. Retrying the batch is safe: every sink is idempotent and
			// the checkpoint was not advanced. Skipped records are filtered by offset.
			c.m.SinkErrors.WithLabelValues(stage(err)).Inc()
			c.log.Error("batch failed; retrying", "partition", p, "attempt", attempt, "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(min(time.Duration(attempt+1)*500*time.Millisecond, 10*time.Second)):
			}
		}
		c.m.HeldPoints.WithLabelValues(label).Set(float64(r.worker.HeldPoints()))
	}
	if r.drain {
		dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		held, err := r.worker.Drain(dctx)
		if err != nil {
			c.log.Error("final checkpoint failed; the next owner replays from the previous one", "partition", p, "err", err)
			return
		}
		c.log.Info("partition drained", "partition", p, "open_window_readings_to_replay", held)
	}
}

func sentAt(r *kgo.Record) int64 {
	for _, h := range r.Headers {
		if h.Key == "sent-at-ns" {
			n, _ := strconv.ParseInt(string(h.Value), 10, 64)
			return n
		}
	}
	return 0
}

func stage(err error) string {
	for _, s := range []string{"history", "hot state", "alerts", "side output", "commit"} {
		if len(err.Error()) >= len(s) && err.Error()[:len(s)] == s {
			return s
		}
	}
	return "other"
}

func (c *Consumer) observe(label string, st Stats, d time.Duration) {
	c.m.BatchSeconds.Observe(d.Seconds())
	c.m.Events.WithLabelValues("accepted").Add(float64(st.Accepted))
	c.m.Events.WithLabelValues("duplicate").Add(float64(st.Duplicates))
	c.m.Events.WithLabelValues("late").Add(float64(st.Late))
	c.m.Events.WithLabelValues("invalid").Add(float64(st.Invalid))
	for _, a := range st.Alerts {
		c.m.Alerts.WithLabelValues(a.Type.String()).Inc()
	}
	now := time.Now()
	for _, a := range st.Aggregates {
		c.m.WindowsClosed.WithLabelValues(a.Window).Inc()
		c.m.WindowCloseLag.WithLabelValues(a.Window).Observe(now.Sub(time.UnixMilli(a.End)).Seconds())
	}
	if st.Checkpointed {
		c.m.Checkpoints.Inc()
	}
}

// Run polls until ctx is cancelled, then drains every partition and leaves the group.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.Close()
	for {
		fetches := c.client.PollRecords(ctx, c.cfg.PollMaxRecords)
		if ctx.Err() != nil {
			c.client.AllowRebalance()
			break
		}
		var fatal error
		fetches.EachError(func(t string, p int32, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			c.log.Error("fetch error", "topic", t, "partition", p, "err", err)
			var nonRetriable interface{ Retriable() bool }
			if errors.As(err, &nonRetriable) && !nonRetriable.Retriable() {
				fatal = err
			}
		})
		if fatal != nil {
			c.client.AllowRebalance()
			return fmt.Errorf("fatal fetch error: %w", fatal)
		}
		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			if len(fp.Records) == 0 {
				return
			}
			c.mu.Lock()
			r := c.runners[fp.Partition]
			c.mu.Unlock()
			if r == nil {
				return // revoked between fetch and dispatch; the new owner re-reads it
			}
			batch := make([]Record, len(fp.Records))
			for i, rec := range fp.Records {
				batch[i] = Record{Partition: rec.Partition, Offset: rec.Offset, TimestampMs: rec.Timestamp.UnixMilli(), Value: rec.Value, SentAtNs: sentAt(rec)}
			}
			last := fp.Records[len(fp.Records)-1].Offset
			c.m.ConsumerLag.WithLabelValues(strconv.Itoa(int(fp.Partition))).Set(float64(fp.HighWatermark - last - 1))
			// Blocking send: this is the backpressure point.
			select {
			case r.in <- batch:
			case <-ctx.Done():
			}
		})
		c.client.AllowRebalance()
	}

	// Graceful shutdown: finish queued batches, close what the watermark allows, checkpoint.
	c.mu.Lock()
	parts := make([]int32, 0, len(c.runners))
	for p := range c.runners {
		parts = append(parts, p)
	}
	c.mu.Unlock()
	c.release(context.Background(), parts, true)
	return nil
}
