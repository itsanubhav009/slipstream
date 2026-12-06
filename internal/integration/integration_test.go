// Package integration runs the processor against real Kafka (Redpanda), Postgres, Redis and
// OpenSearch. It needs KAFKA_BROKERS, DATABASE_URL, REDIS_ADDR and OPENSEARCH_URL, and is
// skipped without KAFKA_BROKERS. CI provides all four as containers.
package integration

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/generator"
	"github.com/itsanubhav009/slipstream/internal/metrics"
	"github.com/itsanubhav009/slipstream/internal/processor"
	"github.com/itsanubhav009/slipstream/internal/sink"
	"github.com/itsanubhav009/slipstream/internal/window"
)

const partitions = 4

type env struct {
	brokers           []string
	db, redis, search string
	suffix            string
}

func setup(t *testing.T) env {
	t.Helper()
	b := os.Getenv("KAFKA_BROKERS")
	if b == "" {
		t.Skip("KAFKA_BROKERS not set; integration tests run in CI")
	}
	e := env{brokers: strings.Split(b, ","), db: os.Getenv("DATABASE_URL"), redis: os.Getenv("REDIS_ADDR"), search: os.Getenv("OPENSEARCH_URL"),
		suffix: strconv.FormatInt(time.Now().UnixNano()%1e9, 36)}
	return e
}

func (e env) topic(name string) string { return name + "-" + e.suffix }

func createTopics(t *testing.T, e env, names ...string) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	res, err := kadm.NewClient(cl).CreateTopics(context.Background(), partitions, 1, nil, names...)
	if err != nil {
		t.Fatal(err)
	}
	if err := res.Error(); err != nil {
		t.Fatal(err)
	}
}

func produce(t *testing.T, e env, topic string, em []generator.Emission) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	recs := make([]*kgo.Record, len(em))
	for i, x := range em {
		v, _ := proto.Marshal(x.Event)
		recs[i] = &kgo.Record{Key: []byte(x.Event.DeviceId), Value: v, Timestamp: time.UnixMilli(x.ArrivalMs)}
	}
	if err := cl.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

var buildOnce sync.Once
var binPath string

func processorBinary(t *testing.T) string {
	buildOnce.Do(func() {
		binPath = filepath.Join(os.TempDir(), "slipstream-processor-test")
		out, err := exec.Command("go", "build", "-race", "-o", binPath, "github.com/itsanubhav009/slipstream/cmd/processor").CombinedOutput()
		if err != nil {
			t.Fatalf("build processor: %v\n%s", err, out)
		}
	})
	return binPath
}

func startProcessor(t *testing.T, e env, metricsPort int) *exec.Cmd {
	cmd := exec.Command(processorBinary(t))
	cmd.Env = append(os.Environ(),
		"KAFKA_BROKERS="+strings.Join(e.brokers, ","), "DATABASE_URL="+e.db, "REDIS_ADDR="+e.redis, "OPENSEARCH_URL="+e.search,
		"TELEMETRY_TOPIC="+e.topic("telemetry"), "ALERTS_TOPIC="+e.topic("alerts"), "LATE_TOPIC="+e.topic("late"),
		"REJECTED_TOPIC="+e.topic("rejected"), "HISTORY_INDEX="+e.topic("history"), "CONSUMER_GROUP="+e.topic("group"),
		"CHECKPOINT_EVERY=500ms", fmt.Sprintf("METRICS_ADDR=127.0.0.1:%d", metricsPort))
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func scrape(port int) map[string]float64 {
	res, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
	if err != nil {
		return nil
	}
	defer res.Body.Close()
	out := map[string]float64{}
	sc := bufio.NewScanner(res.Body)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "slipstream_") {
			if i := strings.LastIndexByte(line, ' '); i > 0 {
				v, _ := strconv.ParseFloat(line[i+1:], 64)
				out[line[:i]] = v
			}
		}
	}
	return out
}

func caughtUp(ports ...int) bool {
	seen := 0
	for _, p := range ports {
		for k, v := range scrape(p) {
			if strings.HasPrefix(k, "slipstream_consumer_lag_records") {
				seen++
				if v != 0 {
					return false
				}
			}
		}
	}
	return seen == partitions
}

// readBack returns each partition's records in offset order, exactly as the processors saw them.
func readBack(t *testing.T, e env, topic string, total int) map[int32][]processor.Record {
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	out := map[int32][]processor.Record{}
	n := 0
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for n < total {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read back %d of %d", n, total)
		}
		fs.EachRecord(func(r *kgo.Record) {
			out[r.Partition] = append(out[r.Partition], processor.Record{Partition: r.Partition, Offset: r.Offset, TimestampMs: r.Timestamp.UnixMilli(), Value: r.Value})
			n++
		})
	}
	return out
}

// memorySinks records what an uninterrupted, single-threaded run produces.
type memorySinks struct {
	aggs     map[string]window.Aggregate
	accepted map[string]*pb.TelemetryEvent
	late     int
}

func (m *memorySinks) WriteHistory(_ context.Context, evs []*pb.TelemetryEvent) error {
	for _, e := range evs {
		m.accepted[sink.DocID(e)] = e
	}
	return nil
}
func (m *memorySinks) UpdateHotState(context.Context, []*pb.TelemetryEvent) error { return nil }
func (m *memorySinks) PublishAlerts(context.Context, []*pb.Alert) error           { return nil }
func (m *memorySinks) PublishRejected(_ context.Context, rs []processor.Rejected) error {
	for _, r := range rs {
		if r.Reason == "late" {
			m.late++
		}
	}
	return nil
}
func (m *memorySinks) Commit(_ context.Context, aggs []window.Aggregate, _ processor.Checkpoint) error {
	for _, a := range aggs {
		m.aggs[fmt.Sprintf("%s|%s|%d", a.DeviceID, a.Window, a.Start)] = a
	}
	return nil
}

func TestKillRestartAndRebalanceAgainstRealKafka(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	createTopics(t, e, e.topic("telemetry"), e.topic("alerts"), e.topic("late"), e.topic("rejected"))
	em, _ := generator.Generate(generator.DefaultConfig(99, 60), 12*60)
	half := len(em) / 2

	pool, err := pgxpool.New(ctx, e.db)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pg := &sink.Postgres{Pool: pool, Group: e.topic("group"), Topic: e.topic("telemetry")}
	if err := pg.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// rollups are keyed by device and window, not by test run: start clean.
	if _, err := pool.Exec(ctx, "TRUNCATE rollups"); err != nil {
		t.Fatal(err)
	}

	produce(t, e, e.topic("telemetry"), em[:half])
	a := startProcessor(t, e, 19301)
	waitFor(t, "first checkpoints", 60*time.Second, func() bool {
		var n int
		_ = pool.QueryRow(ctx, "SELECT count(*) FROM consumer_checkpoints WHERE consumer_group = $1", pg.Group).Scan(&n)
		return n == partitions
	})
	if err := a.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = a.Wait()
	t.Log("processor A killed with SIGKILL after checkpointing")

	produce(t, e, e.topic("telemetry"), em[half:])
	b := startProcessor(t, e, 19302)
	time.Sleep(1500 * time.Millisecond)
	c := startProcessor(t, e, 19303) // joining mid-stream forces a rebalance
	waitFor(t, "both processors caught up", 120*time.Second, func() bool { return caughtUp(19302, 19303) })
	for _, p := range []*exec.Cmd{b, c} {
		_ = p.Process.Signal(syscall.SIGTERM)
		if err := p.Wait(); err != nil {
			t.Fatalf("graceful shutdown failed: %v", err)
		}
	}

	// Expected result: the same worker code run once per partition with no crash.
	parts := readBack(t, e, e.topic("telemetry"), len(em))
	want := &memorySinks{aggs: map[string]window.Aggregate{}, accepted: map[string]*pb.TelemetryEvent{}}
	for p, recs := range parts {
		w := processor.NewWorker(processor.DefaultWorkerConfig(), p, nil, want)
		if _, err := w.Handle(ctx, recs); err != nil {
			t.Fatal(err)
		}
	}

	rows, err := pool.Query(ctx, "SELECT device_id, window_name, window_start_ms, window_end_ms, readings, avg_speed_kmh, max_speed_kmh, idle_ms, distance_km, fuel_burn_pct_per_hour FROM rollups")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]window.Aggregate{}
	for rows.Next() {
		var a window.Aggregate
		if err := rows.Scan(&a.DeviceID, &a.Window, &a.Start, &a.End, &a.Count, &a.AvgSpeed, &a.MaxSpeed, &a.IdleMs, &a.DistanceKm, &a.FuelBurnPctH); err != nil {
			t.Fatal(err)
		}
		got[fmt.Sprintf("%s|%s|%d", a.DeviceID, a.Window, a.Start)] = a
	}
	if len(got) != len(want.aggs) {
		t.Fatalf("rollups: %d windows in Postgres, %d expected", len(got), len(want.aggs))
	}
	for k, a := range want.aggs {
		if got[k] != a {
			t.Fatalf("window %s: got %+v, want %+v", k, got[k], a)
		}
	}
	t.Logf("%d windows identical to an uninterrupted run, after SIGKILL + restart + rebalance", len(got))

	// History: every accepted reading indexed exactly once (ids are deterministic).
	search := &sink.OpenSearch{URL: e.search, Index: e.topic("history"), Client: http.DefaultClient}
	if err := search.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := http.Get(e.search + "/" + e.topic("history") + "/_count")
	if err != nil {
		t.Fatal(err)
	}
	var body strings.Builder
	sc := bufio.NewScanner(res.Body)
	for sc.Scan() {
		body.WriteString(sc.Text())
	}
	res.Body.Close()
	if !strings.Contains(body.String(), fmt.Sprintf(`"count":%d`, len(want.accepted))) {
		t.Fatalf("history count: %s, want %d", body.String(), len(want.accepted))
	}

	// Hot state: each vehicle's newest accepted reading, despite out-of-order delivery.
	rdb := redis.NewClient(&redis.Options{Addr: e.redis})
	defer rdb.Close()
	newest := map[string]*pb.TelemetryEvent{}
	for _, ev := range want.accepted {
		if cur := newest[ev.DeviceId]; cur == nil || ev.EventTimeMs > cur.EventTimeMs {
			newest[ev.DeviceId] = ev
		}
	}
	for id, ev := range newest {
		st, err := (&sink.Redis{Client: rdb}).GetState(ctx, id)
		if err != nil || st == nil || st.EventTimeMs != ev.EventTimeMs || st.SpeedKmh != ev.SpeedKmh {
			t.Fatalf("hot state for %s = %+v (err %v), want reading at %d", id, st, err, ev.EventTimeMs)
		}
	}

	// Late side output: at least every late reading the uninterrupted run saw (a replay may
	// publish some again; the side output is at-least-once).
	late := countTopic(t, e, e.topic("late"))
	if late < want.late || want.late == 0 {
		t.Fatalf("late topic has %d records, uninterrupted run produced %d", late, want.late)
	}
}

func countTopic(t *testing.T, e env, topic string) int {
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ends, err := adm.ListEndOffsets(context.Background(), topic)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	ends.Each(func(o kadm.ListedOffset) { n += int(o.Offset) })
	return n
}

// slowSinks makes every batch take time, so input outruns processing.
type slowSinks struct {
	memorySinks
	delay time.Duration
}

func (s *slowSinks) Commit(ctx context.Context, aggs []window.Aggregate, c processor.Checkpoint) error {
	time.Sleep(s.delay)
	return nil
}

type noCheckpoints struct{}

func (noCheckpoints) LoadCheckpoint(context.Context, int32) (*processor.Checkpoint, error) {
	return nil, nil
}

// I3: a 10x input spike grows consumer lag, not memory.
func TestBackpressureKeepsMemoryFlat(t *testing.T) {
	e := setup(t)
	topic := e.topic("spike")
	createTopics(t, e, topic)
	em, _ := generator.Generate(generator.DefaultConfig(5, 1000), 600) // ~600k readings
	produce(t, e, topic, em)

	cfg := processor.DefaultConsumerConfig(e.brokers)
	cfg.Topic, cfg.Group = topic, e.topic("spike-group")
	cfg.Worker.CheckpointEvery = 0 // commit (and so sleep) on every batch
	sinks := &slowSinks{memorySinks: memorySinks{aggs: map[string]window.Aggregate{}, accepted: map[string]*pb.TelemetryEvent{}}, delay: 20 * time.Millisecond}
	sinks.memorySinks.accepted = nil // do not retain readings: we are measuring the consumer, not the test
	m := metrics.NewProcessor()
	cons, err := processor.NewConsumer(cfg, discardHistory{sinks}, noCheckpoints{}, m, nilLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- cons.Run(ctx) }()

	var peakHeap uint64
	var peakLag float64
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		peakHeap = max(peakHeap, ms.HeapInuse)
		peakLag = max(peakLag, gaugeSum(m))
		time.Sleep(250 * time.Millisecond)
	}
	cancel()
	<-done
	rawBytes := 0
	for _, x := range em {
		rawBytes += proto.Size(x.Event)
	}
	t.Logf("input %d records (%d MB encoded); peak consumer lag %.0f records; peak heap in use %d MB",
		len(em), rawBytes>>20, peakLag, peakHeap>>20)
	if peakLag < float64(len(em))/4 {
		t.Fatalf("lag peaked at %.0f: the sink was not slow enough to build a backlog", peakLag)
	}
	// Window state for 1000 vehicles plus two queued batches per partition, not the backlog.
	if peakHeap > 400<<20 {
		t.Fatalf("heap reached %d MB: memory is growing with the backlog", peakHeap>>20)
	}
}

type discardHistory struct{ *slowSinks }

func (d discardHistory) WriteHistory(context.Context, []*pb.TelemetryEvent) error { return nil }

func gaugeSum(m *metrics.Processor) float64 {
	sum := 0.0
	for p := 0; p < partitions; p++ {
		g, err := m.ConsumerLag.GetMetricWithLabelValues(strconv.Itoa(p))
		if err == nil {
			sum += readGauge(g)
		}
	}
	return sum
}
