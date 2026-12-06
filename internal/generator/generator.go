// Package generator simulates a vehicle fleet emitting telemetry at 1 Hz. It is the test
// instrument for everything else, so it is deterministic from a seed and can inject the
// failure modes the processor must survive: device clock skew, late and very late
// delivery, duplicates and gaps. Every injected anomaly is recorded as ground truth so
// the detector's precision and recall can be measured rather than assumed.
package generator

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
)

type Config struct {
	Seed     uint64
	Vehicles int
	StartMs  int64

	// Delivery faults (fractions of readings).
	LateFraction      float64 // delivered 1-20 s after being taken: within allowed lateness
	VeryLateFraction  float64 // delivered 2-5 min after being taken: beyond allowed lateness
	DuplicateFraction float64 // delivered twice
	GapFraction       float64 // never delivered
	MaxClockSkewMs    int64   // each device's clock is off by a fixed amount in [-max, +max]

	// Injected anomalies, as expected occurrences per vehicle per hour.
	SpeedSpikesPerHour   float64
	TempSpikesPerHour    float64
	HarshBrakesPerHour   float64
	GeofenceExitsPerHour float64
}

func DefaultConfig(seed uint64, vehicles int) Config {
	return Config{
		Seed: seed, Vehicles: vehicles, StartMs: 1_767_225_600_000, // 2026-01-01T00:00:00Z
		LateFraction: 0.02, VeryLateFraction: 0.001, DuplicateFraction: 0.01, GapFraction: 0.005, MaxClockSkewMs: 2_000,
		SpeedSpikesPerHour: 1, TempSpikesPerHour: 1, HarshBrakesPerHour: 1, GeofenceExitsPerHour: 0.5,
	}
}

// Geofence is the circle vehicles are meant to stay inside.
type Geofence struct {
	Lat, Lon, RadiusKm float64
}

// Bengaluru city centre, 12 km radius.
var DefaultGeofence = Geofence{Lat: 12.9716, Lon: 77.5946, RadiusKm: 12}

// Emission is one delivery: the reading plus when it reached the broker. ArrivalMs becomes
// the Kafka record timestamp, which the processor uses instead of its own clock.
type Emission struct {
	Event     *pb.TelemetryEvent
	ArrivalMs int64
}

// Truth is one injected anomaly.
type Truth struct {
	DeviceID    string
	Type        pb.AlertType
	EventTimeMs int64
}

type vehicle struct {
	id                 string
	lat, lon, heading  float64
	speed, cruise      float64
	fuel, temp         float64
	seq                uint64
	skewMs             int64
	stopFor            int // seconds left in a stop
	brakeNext          bool
	outsideFor         int
	savedLat, savedLon float64
}

// Fleet advances one simulated second at a time.
type Fleet struct {
	cfg      Config
	r        *rand.Rand
	vehicles []*vehicle
	second   int64
	pending  []Emission // delayed deliveries not yet due
	Truth    []Truth
}

func NewFleet(cfg Config) *Fleet {
	r := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0xda942042e4dd58b5))
	f := &Fleet{cfg: cfg, r: r}
	for i := 0; i < cfg.Vehicles; i++ {
		// Start somewhere within 8 km of the centre.
		d, a := 8*math.Sqrt(r.Float64()), r.Float64()*2*math.Pi
		f.vehicles = append(f.vehicles, &vehicle{
			id:      fmt.Sprintf("veh-%05d", i),
			lat:     DefaultGeofence.Lat + d/111.0*math.Cos(a),
			lon:     DefaultGeofence.Lon + d/(111.0*math.Cos(DefaultGeofence.Lat*math.Pi/180))*math.Sin(a),
			heading: r.Float64() * 2 * math.Pi,
			cruise:  30 + r.Float64()*30,
			fuel:    60 + r.Float64()*40,
			temp:    88 + r.NormFloat64(),
			skewMs:  int64((r.Float64()*2 - 1) * float64(cfg.MaxClockSkewMs)),
		})
	}
	return f
}

func (f *Fleet) chance(perHour float64) bool { return f.r.Float64() < perHour/3600 }

// Tick simulates one second and returns the deliveries that arrive during it, ordered by
// arrival time. Delayed readings from earlier ticks are released when they fall due.
func (f *Fleet) Tick() []Emission {
	nowMs := f.cfg.StartMs + f.second*1000
	var out []Emission
	for _, v := range f.vehicles {
		ev := f.step(v, nowMs)
		if f.r.Float64() < f.cfg.GapFraction {
			continue
		}
		arrival := nowMs + int64(f.r.IntN(900))
		switch u := f.r.Float64(); {
		case u < f.cfg.VeryLateFraction:
			f.pending = append(f.pending, Emission{ev, nowMs + 120_000 + int64(f.r.IntN(180_000))})
			continue
		case u < f.cfg.VeryLateFraction+f.cfg.LateFraction:
			f.pending = append(f.pending, Emission{ev, nowMs + 1_000 + int64(f.r.IntN(19_000))})
			continue
		}
		out = append(out, Emission{ev, arrival})
		if f.r.Float64() < f.cfg.DuplicateFraction {
			out = append(out, Emission{ev, arrival + int64(f.r.IntN(100))})
		}
	}
	due := nowMs + 1000
	keep := f.pending[:0]
	for _, e := range f.pending {
		if e.ArrivalMs < due {
			out = append(out, e)
		} else {
			keep = append(keep, e)
		}
	}
	f.pending = keep
	sort.SliceStable(out, func(i, j int) bool { return out[i].ArrivalMs < out[j].ArrivalMs })
	f.second++
	return out
}

func (f *Fleet) step(v *vehicle, nowMs int64) *pb.TelemetryEvent {
	r := f.r
	// Speed: mean-reverting toward cruise, with occasional stops (traffic lights, deliveries).
	switch {
	case v.brakeNext:
		v.speed = math.Max(0, v.speed-28) // harsh braking: about -28 km/h in one second
		v.brakeNext = false
	case v.stopFor > 0:
		v.stopFor--
		v.speed = math.Max(0, v.speed-6)
	default:
		if r.Float64() < 1.0/300 {
			v.stopFor = 10 + r.IntN(60)
		}
		v.speed += 0.08*(v.cruise-v.speed) + r.NormFloat64()*1.2
		v.speed = math.Min(110, math.Max(0, v.speed))
	}
	if v.speed > 50 && f.chance(f.cfg.HarshBrakesPerHour*3) { // only possible while fast, so boost the rate
		v.brakeNext = true
		f.Truth = append(f.Truth, Truth{v.id, pb.AlertType_ALERT_TYPE_HARSH_BRAKING, nowMs + 1000 + v.skewMs})
	}

	// Position: drive along the heading, wander, and turn back toward the centre near the fence.
	v.heading += r.NormFloat64() * 0.05
	if dist := haversine(v.lat, v.lon, DefaultGeofence.Lat, DefaultGeofence.Lon); dist > DefaultGeofence.RadiusKm-2 {
		v.heading = math.Atan2(DefaultGeofence.Lon-v.lon, DefaultGeofence.Lat-v.lat)
	}
	km := v.speed / 3600
	v.lat += km / 111.0 * math.Cos(v.heading)
	v.lon += km / (111.0 * math.Cos(v.lat*math.Pi/180)) * math.Sin(v.heading)

	lat, lon := v.lat, v.lon
	if v.outsideFor > 0 {
		v.outsideFor--
		lat, lon = v.savedLat, v.savedLon
	} else if f.chance(f.cfg.GeofenceExitsPerHour) {
		// Report a position 3 km outside the fence for 10 readings.
		v.outsideFor = 9
		b := r.Float64() * 2 * math.Pi
		d := (DefaultGeofence.RadiusKm + 3) / 111.0
		v.savedLat, v.savedLon = DefaultGeofence.Lat+d*math.Cos(b), DefaultGeofence.Lon+d*math.Sin(b)/math.Cos(DefaultGeofence.Lat*math.Pi/180)
		lat, lon = v.savedLat, v.savedLon
		f.Truth = append(f.Truth, Truth{v.id, pb.AlertType_ALERT_TYPE_GEOFENCE_BREACH, nowMs + v.skewMs})
	}

	v.fuel = math.Max(0, v.fuel-km*0.08-0.0002)
	v.temp += 0.05*(88-v.temp) + r.NormFloat64()*0.3
	speed, temp := v.speed, v.temp
	if f.chance(f.cfg.SpeedSpikesPerHour) {
		speed = v.speed + 90 // a sensor glitch, not real motion
		f.Truth = append(f.Truth, Truth{v.id, pb.AlertType_ALERT_TYPE_SPEED_ANOMALY, nowMs + v.skewMs})
	}
	if f.chance(f.cfg.TempSpikesPerHour) {
		temp = v.temp + 25
		f.Truth = append(f.Truth, Truth{v.id, pb.AlertType_ALERT_TYPE_ENGINE_TEMP_ANOMALY, nowMs + v.skewMs})
	}
	var faults []string
	if r.Float64() < 1.0/7200 {
		faults = []string{"P0301"}
	}
	v.seq++
	return &pb.TelemetryEvent{
		DeviceId: v.id, Seq: v.seq, EventTimeMs: nowMs + v.skewMs,
		Lat: lat, Lon: lon, SpeedKmh: round(speed, 2), FuelPct: round(v.fuel, 3), EngineTempC: round(temp, 2), FaultCodes: faults,
	}
}

// Generate runs the fleet for `seconds` and flushes delayed deliveries at the end.
func Generate(cfg Config, seconds int) ([]Emission, []Truth) {
	f := NewFleet(cfg)
	var all []Emission
	for i := 0; i < seconds; i++ {
		all = append(all, f.Tick()...)
	}
	sort.SliceStable(f.pending, func(i, j int) bool { return f.pending[i].ArrivalMs < f.pending[j].ArrivalMs })
	all = append(all, f.pending...)
	return all, f.Truth
}

func round(x float64, places int) float64 {
	p := math.Pow(10, float64(places))
	return math.Round(x*p) / p
}

func haversine(lat1, lon1, lat2, lon2 float64) float64 {
	rad := math.Pi / 180
	dLat, dLon := (lat2-lat1)*rad, (lon2-lon1)*rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * 6371.0088 * math.Asin(math.Min(1, math.Sqrt(a)))
}
