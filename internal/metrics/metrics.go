// Package metrics defines every Prometheus metric Slipstream exports, in one place.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

type Processor struct {
	Registry        *prometheus.Registry
	Events          *prometheus.CounterVec   // outcome: accepted | duplicate | late | invalid
	Alerts          *prometheus.CounterVec   // type
	WindowsClosed   *prometheus.CounterVec   // window: 1m | 5m
	WindowCloseLag  *prometheus.HistogramVec // seconds from window end (event time) to close (wall time)
	ConsumerLag     *prometheus.GaugeVec     // partition: high watermark - next offset
	Checkpoints     prometheus.Counter
	BatchSeconds    prometheus.Histogram
	HeldPoints      *prometheus.GaugeVec // partition: readings held in open panes
	SinkErrors      *prometheus.CounterVec
	AssignedWorkers prometheus.Gauge
	EndToEnd        prometheus.Histogram // produce to durable outputs, for records carrying sent-at-ns
}

func NewProcessor() *Processor {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := &Processor{
		Registry: r,
		Events: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "slipstream_events_total",
			Help: "Telemetry records processed, by outcome."}, []string{"outcome"}),
		Alerts: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "slipstream_alerts_total",
			Help: "Alerts emitted, by type."}, []string{"type"}),
		WindowsClosed: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "slipstream_windows_closed_total",
			Help: "Windows closed and committed."}, []string{"window"}),
		WindowCloseLag: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "slipstream_window_close_lag_seconds",
			Help:    "Wall-clock time between a window's end and its close. At least lateness + out-of-order allowance when live.",
			Buckets: []float64{1, 5, 15, 30, 45, 60, 90, 120, 300, 600}}, []string{"window"}),
		ConsumerLag: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "slipstream_consumer_lag_records",
			Help: "Records between the partition high watermark and the next offset to process."}, []string{"partition"}),
		Checkpoints: prometheus.NewCounter(prometheus.CounterOpts{Name: "slipstream_checkpoints_total",
			Help: "Checkpoint transactions committed to Postgres."}),
		BatchSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "slipstream_batch_seconds",
			Help: "Time to process one fetched batch for one partition, sinks included.", Buckets: prometheus.ExponentialBuckets(0.001, 2, 14)}),
		HeldPoints: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "slipstream_held_points",
			Help: "Readings held in memory in open panes."}, []string{"partition"}),
		SinkErrors: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "slipstream_sink_errors_total",
			Help: "Batches that failed in a sink and were retried."}, []string{"stage"}),
		AssignedWorkers: prometheus.NewGauge(prometheus.GaugeOpts{Name: "slipstream_assigned_partitions",
			Help: "Partitions currently owned by this processor."}),
		EndToEnd: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "slipstream_e2e_latency_seconds",
			Help:    "From produce (sent-at-ns header) to the record's outputs being written. Load tests only.",
			Buckets: []float64{.005, .01, .025, .05, .075, .1, .15, .2, .3, .5, .75, 1, 1.5, 2, 3, 5, 7.5, 10, 15, 20, 30, 60}}),
	}
	r.MustRegister(m.Events, m.Alerts, m.WindowsClosed, m.WindowCloseLag, m.ConsumerLag, m.Checkpoints, m.BatchSeconds, m.HeldPoints, m.SinkErrors, m.AssignedWorkers, m.EndToEnd)
	return m
}

type API struct {
	Registry *prometheus.Registry
	Requests *prometheus.CounterVec   // rpc, code
	Latency  *prometheus.HistogramVec // rpc
	Streams  prometheus.Gauge
	Dropped  prometheus.Counter
}

func NewAPI() *API {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := &API{
		Registry: r,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "slipstream_api_requests_total", Help: "RPCs by method and status code."}, []string{"rpc", "code"}),
		Latency:  prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "slipstream_api_seconds", Help: "RPC latency.", Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14)}, []string{"rpc"}),
		Streams:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "slipstream_api_alert_streams", Help: "Open StreamAlerts subscriptions."}),
		Dropped:  prometheus.NewCounter(prometheus.CounterOpts{Name: "slipstream_api_alerts_dropped_total", Help: "Alerts dropped for subscribers too slow to keep up."}),
	}
	r.MustRegister(m.Requests, m.Latency, m.Streams, m.Dropped)
	return m
}
