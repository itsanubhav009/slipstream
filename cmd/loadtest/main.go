// Command loadtest drives telemetry into Kafka at a target rate while a separately running
// processor consumes it, then reports achieved throughput, end-to-end latency percentiles
// and the processor's peak memory, read from the processor's /metrics endpoint.
//
// Latency is interpolated inside Prometheus histogram buckets, so p99 is an estimate whose
// resolution is the bucket width around it (see slipstream_e2e_latency_seconds buckets).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/itsanubhav009/slipstream/internal/config"
	"github.com/itsanubhav009/slipstream/internal/generator"
)

type Result struct {
	TargetRate    int        `json:"target_rate_per_sec"`
	Vehicles      int        `json:"vehicles"`
	Seconds       int        `json:"seconds"`
	Produced      int64      `json:"produced"`
	ProduceRate   float64    `json:"produce_rate_per_sec"`
	ProcessedRate float64    `json:"processed_rate_per_sec"`
	DrainSeconds  float64    `json:"seconds_to_drain_after_producing"`
	P50, P95, P99 float64    `json:"-"`
	LatencyMs     [3]float64 `json:"e2e_latency_ms_p50_p95_p99"`
	PeakRSSMB     float64    `json:"processor_peak_rss_mb"`
	PeakHeapMB    float64    `json:"processor_peak_heap_mb"`
	PeakLag       float64    `json:"peak_consumer_lag"`
	History       string     `json:"history_sink"`
	StartedAt     time.Time  `json:"started_at"`
}

func main() {
	rate := flag.Int("rate", 50_000, "target readings per second")
	seconds := flag.Int("seconds", 60, "how long to produce")
	vehicles := flag.Int("vehicles", 5_000, "fleet size; simulated time runs rate/vehicles times faster than wall time")
	metricsURL := flag.String("metrics", "http://localhost:9101/metrics", "processor metrics endpoint")
	out := flag.String("out", "", "write the result as JSON here")
	history := flag.String("history-label", "on", "label only: whether the processor under test indexes history")
	flag.Parse()
	if err := run(*rate, *seconds, *vehicles, *metricsURL, *out, *history); err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
}

func run(rate, seconds, vehicles int, metricsURL, out, history string) error {
	cfg := config.Load()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DefaultProduceTopic(cfg.Topic),
		kgo.ProducerLinger(5*time.Millisecond), kgo.MaxBufferedRecords(200_000))
	if err != nil {
		return err
	}
	defer cl.Close()
	if _, err := scrape(metricsURL); err != nil {
		return fmt.Errorf("processor metrics not reachable at %s: %w", metricsURL, err)
	}

	gcfg := generator.DefaultConfig(1, vehicles)
	gcfg.StartMs = time.Now().UnixMilli()
	fleet := generator.NewFleet(gcfg)
	ticksPerSec := float64(rate) / float64(vehicles)
	res := Result{TargetRate: rate, Vehicles: vehicles, Seconds: seconds, History: history, StartedAt: time.Now()}

	ctx := context.Background()
	stopSampling := make(chan struct{})
	samplingDone := make(chan struct{})
	go func() { // sample processor memory and lag every 500 ms
		defer close(samplingDone)
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stopSampling:
				return
			case <-t.C:
				if m, err := scrape(metricsURL); err == nil {
					res.PeakRSSMB = math.Max(res.PeakRSSMB, m.sum("process_resident_memory_bytes")/(1<<20))
					res.PeakHeapMB = math.Max(res.PeakHeapMB, m.sum("go_memstats_heap_inuse_bytes")/(1<<20))
					res.PeakLag = math.Max(res.PeakLag, m.sum("slipstream_consumer_lag_records"))
				}
			}
		}
	}()

	before, _ := scrape(metricsURL)
	var produced, failed atomic.Int64
	start := time.Now()
	totalTicks := int(float64(seconds) * ticksPerSec)
	for i := 0; i < totalTicks; i++ {
		due := start.Add(time.Duration(float64(i) / ticksPerSec * float64(time.Second)))
		if d := time.Until(due); d > 0 {
			time.Sleep(d)
		}
		for _, e := range fleet.Tick() {
			v, _ := proto.Marshal(e.Event)
			rec := &kgo.Record{Key: []byte(e.Event.DeviceId), Value: v, Timestamp: time.UnixMilli(e.ArrivalMs),
				Headers: []kgo.RecordHeader{{Key: "sent-at-ns", Value: []byte(strconv.FormatInt(time.Now().UnixNano(), 10))}}}
			cl.Produce(ctx, rec, func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Add(1)
				}
			})
			produced.Add(1)
		}
	}
	if err := cl.Flush(ctx); err != nil {
		return err
	}
	produceSecs := time.Since(start).Seconds()
	res.Produced = produced.Load() - failed.Load()
	res.ProduceRate = float64(res.Produced) / produceSecs
	if failed.Load() > 0 {
		return fmt.Errorf("%d produce errors", failed.Load())
	}

	// Wait for the processor to drain the backlog.
	drainStart := time.Now()
	deadline := drainStart.Add(5 * time.Minute)
	var after metricsSnapshot
	for {
		after, err = scrape(metricsURL)
		if err == nil && after.sum("slipstream_consumer_lag_records") == 0 &&
			after.sum("slipstream_events_total")-before.sum("slipstream_events_total") >= float64(res.Produced) {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("processor did not catch up within 5 minutes")
		}
		time.Sleep(250 * time.Millisecond)
	}
	res.DrainSeconds = time.Since(drainStart).Seconds()
	close(stopSampling)
	<-samplingDone
	processed := after.sum("slipstream_events_total") - before.sum("slipstream_events_total")
	res.ProcessedRate = processed / (produceSecs + res.DrainSeconds)
	res.LatencyMs = [3]float64{
		1000 * after.quantile("slipstream_e2e_latency_seconds", 0.50, before),
		1000 * after.quantile("slipstream_e2e_latency_seconds", 0.95, before),
		1000 * after.quantile("slipstream_e2e_latency_seconds", 0.99, before),
	}

	fmt.Printf("target %d/s for %d s with %d vehicles (history sink: %s)\n", rate, seconds, vehicles, history)
	fmt.Printf("produced            %10d readings at %.0f/s\n", res.Produced, res.ProduceRate)
	fmt.Printf("processed           %10.0f/s overall, backlog drained %.1f s after producing stopped\n", res.ProcessedRate, res.DrainSeconds)
	fmt.Printf("end-to-end latency  p50 %.0f ms  p95 %.0f ms  p99 %.0f ms (bucket-interpolated)\n", res.LatencyMs[0], res.LatencyMs[1], res.LatencyMs[2])
	fmt.Printf("processor peak      RSS %.0f MB, heap %.0f MB, consumer lag %.0f records\n", res.PeakRSSMB, res.PeakHeapMB, res.PeakLag)
	if out != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		return os.WriteFile(out, append(b, '\n'), 0o644)
	}
	return nil
}

type metricsSnapshot map[string]float64

func scrape(url string) (metricsSnapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	m := metricsSnapshot{}
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		if i := strings.LastIndexByte(line, ' '); i > 0 {
			if v, err := strconv.ParseFloat(line[i+1:], 64); err == nil {
				m[line[:i]] = v
			}
		}
	}
	return m, sc.Err()
}

// sum adds every series of a metric name, across labels.
func (m metricsSnapshot) sum(name string) float64 {
	t := 0.0
	for k, v := range m {
		if k == name || strings.HasPrefix(k, name+"{") {
			t += v
		}
	}
	return t
}

// quantile estimates a quantile from the histogram's bucket counts gained since `base`,
// interpolating linearly inside the bucket that contains it (as PromQL's histogram_quantile does).
func (m metricsSnapshot) quantile(name string, q float64, base metricsSnapshot) float64 {
	type bucket struct{ le, count float64 }
	var bs []bucket
	for k, v := range m {
		if !strings.HasPrefix(k, name+"_bucket{") {
			continue
		}
		i := strings.Index(k, `le="`)
		leStr := k[i+4 : strings.Index(k[i+4:], `"`)+i+4]
		le := math.Inf(1)
		if leStr != "+Inf" {
			le, _ = strconv.ParseFloat(leStr, 64)
		}
		bs = append(bs, bucket{le, v - base[k]})
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].le < bs[j].le })
	if len(bs) == 0 || bs[len(bs)-1].count == 0 {
		return math.NaN()
	}
	rank := q * bs[len(bs)-1].count
	prevLe, prevCount := 0.0, 0.0
	for _, b := range bs {
		if b.count >= rank {
			if math.IsInf(b.le, 1) {
				return prevLe
			}
			return prevLe + (b.le-prevLe)*(rank-prevCount)/(b.count-prevCount)
		}
		prevLe, prevCount = b.le, b.count
	}
	return prevLe
}
