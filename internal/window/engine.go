package window

import (
	"math"
	"sort"
)

// Config sets the time rules. All values are milliseconds of event time.
type Config struct {
	PaneMs            int64 // tumbling window size, and the hop of the sliding window
	SlidingPanes      int   // sliding window size = SlidingPanes * PaneMs
	OutOfOrderMs      int64 // watermark = max event time seen - OutOfOrderMs
	AllowedLatenessMs int64 // a window accepts events until watermark >= end + AllowedLatenessMs
}

func DefaultConfig() Config {
	return Config{PaneMs: 60_000, SlidingPanes: 5, OutOfOrderMs: 5_000, AllowedLatenessMs: 30_000}
}

// Outcome of offering one event to the engine.
type Outcome int

const (
	Accepted  Outcome = iota
	Duplicate         // same (device, event time, seq) already in its pane
	Late              // its pane already closed: goes to the side output, never silently dropped
)

type paneKey struct {
	device string
	start  int64
}

type dedupeKey struct {
	ts  int64
	seq uint64
}

type openPane struct {
	pts       []Point
	seen      map[dedupeKey]struct{}
	minOffset int64
	maxBefore int64
}

type deviceState struct {
	summaries   []Summary // closed panes still needed by a sliding window that has not closed
	pendingEnds []int64   // ends of sliding windows waiting to close, ascending, unique
}

// Engine is the windowing state of ONE Kafka partition. Devices are keyed to partitions,
// so a device's windows live in exactly one engine and no cross-partition clock exists.
// The engine is deterministic: the same records in the same order, starting from the
// same restored max event time, produce the same outcomes and the same aggregates,
// however the records are batched.
type Engine struct {
	cfg          Config
	maxEventTime int64
	open         map[paneKey]*openPane
	devices      map[string]*deviceState
}

// NoEventTime is the max event time of an engine that has seen nothing.
const NoEventTime = math.MinInt64

func NewEngine(cfg Config) *Engine {
	return &Engine{cfg: cfg, maxEventTime: NoEventTime, open: map[paneKey]*openPane{}, devices: map[string]*deviceState{}}
}

// Restore sets the max event time from a checkpoint before replaying from its offset.
func (e *Engine) Restore(maxEventTime int64) { e.maxEventTime = maxEventTime }

func (e *Engine) MaxEventTime() int64 { return e.maxEventTime }

// Watermark: the engine's claim that no more events older than this will arrive,
// except stragglers within the allowed lateness.
func (e *Engine) Watermark() int64 {
	if e.maxEventTime == NoEventTime {
		return NoEventTime
	}
	return e.maxEventTime - e.cfg.OutOfOrderMs
}

func (e *Engine) closed(end int64) bool {
	wm := e.Watermark()
	return wm != NoEventTime && end+e.cfg.AllowedLatenessMs <= wm
}

// Add offers one event. The lateness decision uses the watermark as it stands before
// this event, and depends only on event times already seen, never on wall-clock time.
func (e *Engine) Add(device string, p Point) Outcome {
	start := FloorTo(p.TsMs, e.cfg.PaneMs)
	if e.closed(start + e.cfg.PaneMs) {
		return Late
	}
	k := paneKey{device, start}
	op := e.open[k]
	if op == nil {
		op = &openPane{seen: map[dedupeKey]struct{}{}, minOffset: p.Offset, maxBefore: e.maxEventTime}
		e.open[k] = op
	}
	dk := dedupeKey{p.TsMs, p.Seq}
	if _, dup := op.seen[dk]; dup {
		return Duplicate
	}
	op.seen[dk] = struct{}{}
	op.pts = append(op.pts, p)
	if p.TsMs > e.maxEventTime {
		e.maxEventTime = p.TsMs
	}
	return Accepted
}

// Advance closes every pane and sliding window the watermark has passed and returns
// their aggregates in a deterministic order (by end, then window, then device).
func (e *Engine) Advance() []Aggregate {
	var out []Aggregate

	var closing []paneKey
	for k := range e.open {
		if e.closed(k.start + e.cfg.PaneMs) {
			closing = append(closing, k)
		}
	}
	sort.Slice(closing, func(i, j int) bool {
		if closing[i].start != closing[j].start {
			return closing[i].start < closing[j].start
		}
		return closing[i].device < closing[j].device
	})
	slidingSize := int64(e.cfg.SlidingPanes) * e.cfg.PaneMs
	for _, k := range closing {
		op := e.open[k]
		delete(e.open, k)
		s := summarize(k.start, k.start+e.cfg.PaneMs, op.pts, op.minOffset, op.maxBefore)
		out = append(out, Combine(k.device, "1m", s.Start, s.End, []Summary{s}))
		d := e.device(k.device)
		d.summaries = insertSummary(d.summaries, s)
		for i := 0; i < e.cfg.SlidingPanes; i++ {
			d.pendingEnds = insertEnd(d.pendingEnds, s.End+int64(i)*e.cfg.PaneMs)
		}
	}

	names := make([]string, 0, len(e.devices))
	for name := range e.devices {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		d := e.devices[name]
		for len(d.pendingEnds) > 0 && e.closed(d.pendingEnds[0]) {
			end := d.pendingEnds[0]
			d.pendingEnds = d.pendingEnds[1:]
			start := end - slidingSize
			var in []Summary
			for _, s := range d.summaries {
				if s.Start >= start && s.End <= end {
					in = append(in, s)
				}
			}
			if len(in) > 0 {
				out = append(out, Combine(name, "5m", start, end, in))
			}
		}
		// Keep only summaries some pending sliding window still needs.
		if len(d.pendingEnds) == 0 {
			delete(e.devices, name)
			continue
		}
		oldestNeeded := d.pendingEnds[0] - slidingSize
		keep := d.summaries[:0]
		for _, s := range d.summaries {
			if s.Start >= oldestNeeded {
				keep = append(keep, s)
			}
		}
		d.summaries = keep
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].End != out[j].End {
			return out[i].End < out[j].End
		}
		if out[i].Window != out[j].Window {
			return out[i].Window < out[j].Window
		}
		return out[i].DeviceID < out[j].DeviceID
	})
	return out
}

// Checkpoint returns where a restarted consumer must resume, given the offset after the
// last record processed. Every event still held in memory (an open pane, or a closed pane
// a sliding window still needs) must be re-read, so the checkpoint offset is the smallest
// offset among them. It is paired with the max event time as it was just before that
// record, so the replay makes the same lateness decisions as the original run.
// Call Advance first, or windows that could have closed hold the checkpoint back.
//
// Windows already written before the checkpoint can be recomputed during replay from only
// the events at or after the checkpoint offset, so the sink must be first-write-wins:
// a closed window is immutable. Every window not yet written when the checkpoint was
// taken has all its panes at or after the checkpoint offset, so its first write is complete.
func (e *Engine) Checkpoint(nextOffset int64) (offset int64, maxEventTime int64) {
	offset, maxEventTime = nextOffset, e.maxEventTime
	consider := func(minOffset, maxBefore int64) {
		if minOffset < offset {
			offset, maxEventTime = minOffset, maxBefore
		}
	}
	for _, op := range e.open {
		consider(op.minOffset, op.maxBefore)
	}
	for _, d := range e.devices {
		for _, s := range d.summaries {
			consider(s.MinOffset, s.MaxEventTimeBefore)
		}
	}
	return offset, maxEventTime
}

// OpenPanes and HeldPoints report memory held, for metrics and the backpressure test.
func (e *Engine) OpenPanes() int { return len(e.open) }

func (e *Engine) HeldPoints() int {
	n := 0
	for _, op := range e.open {
		n += len(op.pts)
	}
	return n
}

func (e *Engine) device(name string) *deviceState {
	d := e.devices[name]
	if d == nil {
		d = &deviceState{}
		e.devices[name] = d
	}
	return d
}

func insertSummary(list []Summary, s Summary) []Summary {
	i := sort.Search(len(list), func(i int) bool { return list[i].Start >= s.Start })
	list = append(list, Summary{})
	copy(list[i+1:], list[i:])
	list[i] = s
	return list
}

func insertEnd(list []int64, v int64) []int64 {
	i := sort.Search(len(list), func(i int) bool { return list[i] >= v })
	if i < len(list) && list[i] == v {
		return list
	}
	list = append(list, 0)
	copy(list[i+1:], list[i:])
	list[i] = v
	return list
}
