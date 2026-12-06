package anomaly

import (
	"fmt"
	"math"
	"sort"
	"testing"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/generator"
)

var fence = Fence{Lat: 12.9716, Lon: 77.5946, RadiusKm: 12}

func ev(seq uint64, ts int64, speed, temp float64) *pb.TelemetryEvent {
	return &pb.TelemetryEvent{DeviceId: "v", Seq: seq, EventTimeMs: ts, Lat: fence.Lat, Lon: fence.Lon, SpeedKmh: speed, EngineTempC: temp}
}

func types(as []*pb.Alert) []pb.AlertType {
	var out []pb.AlertType
	for _, a := range as {
		out = append(out, a.Type)
	}
	return out
}

func TestSpikeAfterWarmupFiresAndDoesNotPoisonTheBaseline(t *testing.T) {
	d := New(DefaultConfig(fence))
	for i := 0; i < 60; i++ {
		if a := d.Observe(ev(uint64(i), int64(i)*1000, 40+math.Sin(float64(i))*3, 88)); len(a) > 0 {
			t.Fatalf("normal reading %d alerted: %v", i, types(a))
		}
	}
	if got := types(d.Observe(ev(60, 60_000, 130, 88))); len(got) != 1 || got[0] != pb.AlertType_ALERT_TYPE_SPEED_ANOMALY {
		t.Fatalf("spike: got %v", got)
	}
	// Back to the true speed: a 90 km/h drop in one second, but not harsh braking.
	if got := types(d.Observe(ev(61, 61_000, 40, 88))); len(got) != 0 {
		t.Fatalf("return from a glitch alerted: %v", got)
	}
	// A second glitch must still fire: the first was kept out of the baseline.
	if got := types(d.Observe(ev(62, 62_000, 130, 88))); len(got) == 0 {
		t.Fatal("second spike was hidden by the first")
	}
}

func TestParkedVehicleDoesNotFireOnNoise(t *testing.T) {
	d := New(DefaultConfig(fence))
	for i := 0; i < 100; i++ {
		d.Observe(ev(uint64(i), int64(i)*1000, 0, 88))
	}
	// The baseline std of a parked vehicle is 0. Pulling away is not an anomaly, and
	// neither is stopping again.
	for i, speed := range []float64{4, 8, 7, 3, 0} {
		if a := d.Observe(ev(uint64(100+i), int64(100+i)*1000, speed, 88)); len(a) > 0 {
			t.Fatalf("normal driving alerted: %v", types(a))
		}
	}
}

func TestHarshBrakingNeedsConsecutiveInOrderReadings(t *testing.T) {
	d := New(DefaultConfig(fence))
	d.Observe(ev(1, 1000, 70, 88))
	if got := types(d.Observe(ev(2, 2000, 45, 88))); len(got) != 1 || got[0] != pb.AlertType_ALERT_TYPE_HARSH_BRAKING {
		t.Fatalf("70 to 45 km/h in 1 s: got %v", got)
	}
	d2 := New(DefaultConfig(fence))
	d2.Observe(ev(1, 1000, 70, 88))
	if a := d2.Observe(ev(3, 2000, 45, 88)); len(a) > 0 { // seq gap: a reading is missing in between
		t.Fatal("compared readings across a gap")
	}
	if a := d2.Observe(ev(2, 1500, 0, 88)); len(a) > 0 { // arrives late, out of order
		t.Fatal("compared an out-of-order reading")
	}
}

func TestGeofenceAlertsOnceOnExit(t *testing.T) {
	d := New(DefaultConfig(fence))
	d.Observe(ev(1, 1000, 30, 88))
	out := ev(2, 2000, 30, 88)
	out.Lat += 0.2 // about 22 km north
	if got := types(d.Observe(out)); len(got) != 1 || got[0] != pb.AlertType_ALERT_TYPE_GEOFENCE_BREACH {
		t.Fatalf("exit: got %v", got)
	}
	still := ev(3, 3000, 30, 88)
	still.Lat += 0.2
	if a := d.Observe(still); len(a) > 0 {
		t.Fatal("alerted again while still outside")
	}
}

// TestDetectorQuality measures precision and recall per alert type against the generator's
// ground truth. Run with -v to print the table recorded in docs/BENCHMARK.md.
func TestDetectorQuality(t *testing.T) {
	cfg := generator.DefaultConfig(2026, 200)
	em, truth := generator.Generate(cfg, 2*3600)
	d := New(DefaultConfig(Fence(generator.DefaultGeofence)))
	type key struct {
		dev string
		ts  int64
		seq uint64
	}
	seen := map[key]bool{}
	var alerts []*pb.Alert
	for _, e := range em {
		k := key{e.Event.DeviceId, e.Event.EventTimeMs, e.Event.Seq}
		if seen[k] {
			continue // duplicates are removed upstream of the detector
		}
		seen[k] = true
		alerts = append(alerts, d.Observe(e.Event)...)
	}

	all := []pb.AlertType{pb.AlertType_ALERT_TYPE_SPEED_ANOMALY, pb.AlertType_ALERT_TYPE_ENGINE_TEMP_ANOMALY, pb.AlertType_ALERT_TYPE_HARSH_BRAKING, pb.AlertType_ALERT_TYPE_GEOFENCE_BREACH}
	const tolMs = 1_500
	t.Logf("%d vehicles x 2 h, %d readings, %d injected anomalies", cfg.Vehicles, len(seen), len(truth))
	t.Logf("%-26s %8s %8s %6s %6s %10s %8s", "type", "injected", "alerts", "TP", "FP", "precision", "recall")
	for _, typ := range all {
		var tr []generator.Truth
		for _, x := range truth {
			if x.Type == typ {
				tr = append(tr, x)
			}
		}
		var al []*pb.Alert
		for _, a := range alerts {
			if a.Type == typ {
				al = append(al, a)
			}
		}
		matched := make([]bool, len(tr))
		tp := 0
		sort.Slice(al, func(i, j int) bool { return al[i].EventTimeMs < al[j].EventTimeMs })
		for _, a := range al {
			for i, x := range tr {
				if !matched[i] && x.DeviceID == a.DeviceId && abs(x.EventTimeMs-a.EventTimeMs) <= tolMs {
					matched[i] = true
					tp++
					break
				}
			}
		}
		fp := len(al) - tp
		precision := ratio(tp, len(al))
		recall := ratio(tp, len(tr))
		t.Logf("%-26s %8d %8d %6d %6d %10.3f %8.3f", typ, len(tr), len(al), tp, fp, precision, recall)
		if len(tr) < 20 {
			t.Errorf("%v: only %d injected; the measurement is not meaningful", typ, len(tr))
		}
		if recall < 0.85 || precision < 0.85 {
			t.Errorf("%v below the 0.85 bar: precision %.3f recall %.3f", typ, precision, recall)
		}
	}
}

func abs(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

func ratio(a, b int) float64 {
	if b == 0 {
		return math.NaN()
	}
	return float64(a) / float64(b)
}

var _ = fmt.Sprintf
