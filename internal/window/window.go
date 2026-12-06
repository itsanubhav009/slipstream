// Package window holds the event-time windowing engine: panes, watermarks, lateness,
// and the tumbling and sliding aggregates built from them. It has no I/O, so every
// rule about time is unit-tested directly.
//
// Design: every event lands in exactly one 1-minute pane per device. A tumbling
// 1-minute window IS a pane. A sliding 5-minute window (hop 1 minute) is the
// combination of 5 consecutive pane summaries, so raw points are kept only for the
// pane they belong to (about 60 per device), never for every overlapping window.
package window

import (
	"math"
	"sort"
)

// Point is the part of a reading the aggregates need.
type Point struct {
	TsMs   int64
	Seq    uint64
	Lat    float64
	Lon    float64
	Speed  float64 // km/h
	Fuel   float64 // percent
	Offset int64   // Kafka offset that carried it; used to compute the safe checkpoint
}

// IdleSpeedKmh: below this a vehicle counts as idle.
const IdleSpeedKmh = 1.0

// Summary is a closed pane reduced to what aggregation needs: totals for the inside of
// the pane plus its first and last point, so neighbouring panes can be stitched together.
type Summary struct {
	Start, End  int64
	Count       int
	SpeedSum    float64
	SpeedMax    float64
	IdleMs      int64
	DistanceKm  float64
	First, Last Point
	MinOffset   int64
	// MaxEventTimeBefore is the partition's max event time just before this pane's first
	// record was processed. It is what a checkpoint at MinOffset must restore.
	MaxEventTimeBefore int64
}

// Aggregate is one closed window for one device, as written to the rollups table.
type Aggregate struct {
	DeviceID     string
	Window       string // "1m" or "5m"
	Start, End   int64
	Count        int
	AvgSpeed     float64
	MaxSpeed     float64
	IdleMs       int64
	DistanceKm   float64
	FuelBurnPctH float64 // fuel percentage points per hour; positive means fuel was used
}

// Haversine distance in kilometres.
func Haversine(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 6371.0088
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLon := (lon2 - lon1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * r * math.Asin(math.Min(1, math.Sqrt(a)))
}

// segment returns the idle time and distance between two consecutive points.
// The interval counts as idle if both ends are below the idle speed.
func segment(a, b Point) (idleMs int64, km float64) {
	if a.Speed < IdleSpeedKmh && b.Speed < IdleSpeedKmh {
		idleMs = b.TsMs - a.TsMs
	}
	return idleMs, Haversine(a.Lat, a.Lon, b.Lat, b.Lon)
}

// MaxSegmentGapMs: two points further apart than this are not joined into a segment,
// because the vehicle's path in between is unknown (a gap in the data).
const MaxSegmentGapMs = 30_000

func summarize(start, end int64, pts []Point, minOffset, maxBefore int64) Summary {
	sort.Slice(pts, func(i, j int) bool {
		if pts[i].TsMs != pts[j].TsMs {
			return pts[i].TsMs < pts[j].TsMs
		}
		return pts[i].Seq < pts[j].Seq
	})
	s := Summary{Start: start, End: end, Count: len(pts), First: pts[0], Last: pts[len(pts)-1], MinOffset: minOffset, MaxEventTimeBefore: maxBefore}
	for i, p := range pts {
		s.SpeedSum += p.Speed
		s.SpeedMax = math.Max(s.SpeedMax, p.Speed)
		if i > 0 && p.TsMs-pts[i-1].TsMs <= MaxSegmentGapMs {
			idle, km := segment(pts[i-1], p)
			s.IdleMs += idle
			s.DistanceKm += km
		}
	}
	return s
}

// Combine merges consecutive pane summaries (sorted by Start) into one aggregate,
// stitching the segment across each pane boundary.
func Combine(deviceID, name string, start, end int64, panes []Summary) Aggregate {
	agg := Aggregate{DeviceID: deviceID, Window: name, Start: start, End: end}
	var speedSum float64
	for i, p := range panes {
		agg.Count += p.Count
		speedSum += p.SpeedSum
		agg.MaxSpeed = math.Max(agg.MaxSpeed, p.SpeedMax)
		agg.IdleMs += p.IdleMs
		agg.DistanceKm += p.DistanceKm
		if i > 0 && p.First.TsMs-panes[i-1].Last.TsMs <= MaxSegmentGapMs {
			idle, km := segment(panes[i-1].Last, p.First)
			agg.IdleMs += idle
			agg.DistanceKm += km
		}
	}
	if agg.Count > 0 {
		agg.AvgSpeed = speedSum / float64(agg.Count)
	}
	first, last := panes[0].First, panes[len(panes)-1].Last
	if hours := float64(last.TsMs-first.TsMs) / 3_600_000; hours > 0 {
		agg.FuelBurnPctH = (first.Fuel - last.Fuel) / hours
	}
	return agg
}

// FloorTo rounds t down to a multiple of step, correctly for negative t too.
func FloorTo(t, step int64) int64 {
	q := t / step
	if t%step != 0 && t < 0 {
		q--
	}
	return q * step
}
