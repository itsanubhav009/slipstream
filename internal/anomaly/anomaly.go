// Package anomaly detects per-vehicle anomalies on the raw stream: rolling z-scores for
// speed glitches and engine temperature, harsh braking from consecutive readings, and
// geofence exits. State is per device and the detector sees one partition's events in arrival
// order, so it needs no locking and makes no assumption about global order.
package anomaly

import (
	"fmt"
	"math"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/window"
)

type Config struct {
	Window          int     // readings in the rolling baseline
	Warmup          int     // readings before z-scores are trusted
	SpeedZ          float64 // upward z of acceleration at or above this is a speed anomaly
	TempZ           float64 // |z| of engine temperature at or above this is an anomaly
	MinAccelStd     float64 // floor on the baseline std (km/h per s), so a steady vehicle cannot fire on noise
	MinTempStd      float64
	HarshBrakeKmhPS float64 // deceleration at or above this between consecutive readings
	MaxBrakeGapMs   int64   // readings further apart than this are not compared
	Fence           Fence
}

type Fence struct{ Lat, Lon, RadiusKm float64 }

// DefaultConfig holds the thresholds tuned on generated data; see docs/BENCHMARK.md for
// the measured precision and recall at these values.
func DefaultConfig(f Fence) Config {
	return Config{
		Window: 120, Warmup: 30, SpeedZ: 8, TempZ: 6, MinAccelStd: 1, MinTempStd: 0.5,
		HarshBrakeKmhPS: 18, MaxBrakeGapMs: 1_500, Fence: f,
	}
}

// Rolling is a fixed-size window of recent values with O(1) mean and standard deviation.
type Rolling struct {
	buf     []float64
	next, n int
	sum, sq float64
}

func NewRolling(size int) *Rolling { return &Rolling{buf: make([]float64, size)} }

func (r *Rolling) Add(x float64) {
	if r.n == len(r.buf) {
		old := r.buf[r.next]
		r.sum -= old
		r.sq -= old * old
	} else {
		r.n++
	}
	r.buf[r.next] = x
	r.sum += x
	r.sq += x * x
	r.next = (r.next + 1) % len(r.buf)
}

func (r *Rolling) Count() int { return r.n }

func (r *Rolling) MeanStd() (float64, float64) {
	if r.n == 0 {
		return 0, 0
	}
	mean := r.sum / float64(r.n)
	v := r.sq/float64(r.n) - mean*mean
	return mean, math.Sqrt(math.Max(0, v)) // clamp: float cancellation can go slightly negative
}

type device struct {
	accel, temp *Rolling
	last        *pb.TelemetryEvent
	lastGlitch  bool // the previous reading was flagged as a speed glitch
	inside      bool
	seenPos     bool
}

type Detector struct {
	cfg     Config
	devices map[string]*device
}

func New(cfg Config) *Detector { return &Detector{cfg: cfg, devices: map[string]*device{}} }

// AlertID is a pure function of the alert, so a replay after a restart emits the same id
// and downstream consumers can dedupe.
func AlertID(deviceID string, t pb.AlertType, eventTimeMs int64) string {
	return fmt.Sprintf("%s:%d:%d", deviceID, int32(t), eventTimeMs)
}

func (d *Detector) alert(ev *pb.TelemetryEvent, t pb.AlertType, value, threshold float64, detail string) *pb.Alert {
	return &pb.Alert{
		Id: AlertID(ev.DeviceId, t, ev.EventTimeMs), DeviceId: ev.DeviceId, Type: t, EventTimeMs: ev.EventTimeMs,
		Value: value, Threshold: threshold, Detail: detail,
	}
}

// zcheck scores x against the baseline. Anomalous values are kept out of the baseline so
// one spike does not inflate the std and hide the next one. That is only safe for
// quantities that return to normal on their own (temperature noise, acceleration); on raw
// speed it would freeze the baseline the first time a vehicle stopped.
func (d *Detector) zcheck(r *Rolling, x, minStd, limit float64, upwardOnly bool) (z float64, anomalous bool) {
	if r.Count() >= d.cfg.Warmup {
		mean, std := r.MeanStd()
		z = (x - mean) / math.Max(std, minStd)
		if z >= limit || (!upwardOnly && z <= -limit) {
			return z, true
		}
	}
	r.Add(x)
	return z, false
}

// Observe takes one accepted (validated, deduplicated) reading and returns any alerts.
func (d *Detector) Observe(ev *pb.TelemetryEvent) []*pb.Alert {
	st := d.devices[ev.DeviceId]
	if st == nil {
		st = &device{accel: NewRolling(d.cfg.Window), temp: NewRolling(d.cfg.Window)}
		d.devices[ev.DeviceId] = st
	}
	var out []*pb.Alert
	if z, bad := d.zcheck(st.temp, ev.EngineTempC, d.cfg.MinTempStd, d.cfg.TempZ, false); bad {
		out = append(out, d.alert(ev, pb.AlertType_ALERT_TYPE_ENGINE_TEMP_ANOMALY, ev.EngineTempC, d.cfg.TempZ, fmt.Sprintf("engine temp z=%.1f", z)))
	}

	// Ordering-sensitive checks only compare a reading with its immediate predecessor,
	// and ignore anything that arrives out of order.
	if st.last != nil && ev.EventTimeMs <= st.last.EventTimeMs {
		return out
	}
	glitch := false
	// After a glitch, the change from the bogus value to this one is meaningless: it would
	// inflate the baseline (hiding the next glitch) and look like hard braking. Skip it.
	if p := st.last; p != nil && ev.Seq == p.Seq+1 && !st.lastGlitch {
		if dt := ev.EventTimeMs - p.EventTimeMs; dt > 0 && dt <= d.cfg.MaxBrakeGapMs {
			accel := (ev.SpeedKmh - p.SpeedKmh) / (float64(dt) / 1000)
			// A speed glitch is an acceleration no road vehicle can produce. Upward only: a
			// stop is a normal deceleration, and hard deceleration is the braking check's job.
			if z, bad := d.zcheck(st.accel, accel, d.cfg.MinAccelStd, d.cfg.SpeedZ, true); bad {
				glitch = true
				out = append(out, d.alert(ev, pb.AlertType_ALERT_TYPE_SPEED_ANOMALY, ev.SpeedKmh, d.cfg.SpeedZ, fmt.Sprintf("accel %.0f km/h/s, z=%.1f", accel, z)))
			}
			if decel := -accel; decel >= d.cfg.HarshBrakeKmhPS {
				out = append(out, d.alert(ev, pb.AlertType_ALERT_TYPE_HARSH_BRAKING, decel, d.cfg.HarshBrakeKmhPS, fmt.Sprintf("%.0f km/h/s", decel)))
			}
		}
	}
	st.lastGlitch = glitch
	inside := window.Haversine(ev.Lat, ev.Lon, d.cfg.Fence.Lat, d.cfg.Fence.Lon) <= d.cfg.Fence.RadiusKm
	if st.seenPos && st.inside && !inside {
		out = append(out, d.alert(ev, pb.AlertType_ALERT_TYPE_GEOFENCE_BREACH, 0, d.cfg.Fence.RadiusKm, "left geofence"))
	}
	st.inside, st.seenPos, st.last = inside, true, ev
	return out
}
