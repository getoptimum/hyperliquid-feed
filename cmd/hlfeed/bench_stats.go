package main

import (
	"math"
	"slices"
	"strings"
	"sync"
	"time"
)

// benchSample is one event observed on both Optimum and the public feed from the same host.
type benchSample struct {
	Feed      string  `json:"feed"`
	Metro     string  `json:"metro"`
	Symbol    string  `json:"symbol,omitempty"`
	EventID   uint64  `json:"event_id"`
	OptimumNs int64   `json:"optimum_ns"`
	PublicNs  int64   `json:"public_ns"`
	DeltaMs   float64 `json:"delta_ms"` // optimum_ns - public_ns in ms; negative means Optimum arrived first
	LeadMs    float64 `json:"lead_ms"`  // -DeltaMs; positive means Optimum arrived first
}

// benchSummary holds the computed statistics for one feed race.
type benchSummary struct {
	Feed           string
	Label          string
	Metro          string
	Symbol         string
	OptimumURL     string
	PublicURL      string
	Elapsed        time.Duration
	Matched        int
	PublicMsgs     int // distinct public messages among matched events; trades of one block share one
	OptimumTotal   int
	PublicTotal    int
	OptimumMissed  int
	PublicMissed   int
	Settled        int // events matched or missed, the coverage base
	OptimumLag     int
	MedianLeadMs   float64
	P95LeadMs      float64
	P05LeadMs      float64
	FirstPct       float64
	OptimumLatePct float64
	PublicLatePct  float64
	Sparkline      string
	Samples        []benchSample
	OptimumErr     string
	PublicErr      string
}

// OptimumPct and PublicPct are the shares of settled events each side delivered.
func (s *benchSummary) OptimumPct() float64 { return coveragePct(s.Settled, s.OptimumMissed) }
func (s *benchSummary) PublicPct() float64  { return coveragePct(s.Settled, s.PublicMissed) }

func coveragePct(settled, missed int) float64 {
	if settled == 0 {
		return 0
	}
	return 100 * float64(settled-missed) / float64(settled)
}

const (
	sideOptimum = iota
	sidePublic
)

// benchMissAfter is how long an event may wait for the other feed before that feed counts as missing it.
const benchMissAfter = 10 * time.Second

// benchForgetAfter is how long a settled event's ID is kept, so a late arrival is not taken for a new event.
const benchForgetAfter = time.Minute

type benchEvent struct {
	id    uint64
	first int64
	at    [2]int64 // arrival per side, 0 until seen
	// counted is false for events first seen before both sides were live: one side could not have seen them.
	counted bool
	settled bool
}

// benchTracker pairs event arrivals from Optimum and the public feed on one host clock.
type benchTracker struct {
	feed    string
	metro   string
	symbol  string
	want    int
	done    chan struct{}
	once    sync.Once
	mu      sync.Mutex
	live    [2]bool
	events  map[uint64]*benchEvent
	order   []*benchEvent // pending, by first arrival, for expiry
	settled []*benchEvent // by first arrival, until forgotten
	// sequenced feeds number events contiguously: Optimum's first ID is where it joined, and lower
	// public IDs are the relay's connect backlog, which Optimum never sends.
	sequenced bool
	floor     uint64
	seen      [2]int
	missed    [2]int
	base      int // counted events settled, matched or missed
	samples   []benchSample
	lag       int
}

func newBenchTracker(feed, metro, symbol string, want int) *benchTracker {
	return &benchTracker{
		feed:   feed,
		metro:  metro,
		symbol: symbol,
		want:   want,
		done:   make(chan struct{}),
		events: map[uint64]*benchEvent{},
	}
}

func (t *benchTracker) markLive(side int) {
	t.mu.Lock()
	t.live[side] = true
	t.mu.Unlock()
}

func (t *benchTracker) isLive(side int) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.live[side]
}

func (t *benchTracker) recordOptimum(id uint64, ns int64) { t.record(sideOptimum, id, ns) }
func (t *benchTracker) recordPublic(id uint64, ns int64)  { t.record(sidePublic, id, ns) }

func (t *benchTracker) record(side int, id uint64, ns int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(ns)
	if t.sequenced && t.floor == 0 && side == sideOptimum {
		t.setFloorLocked(id)
	}
	ev := t.events[id]
	if ev == nil {
		ev = &benchEvent{id: id, first: ns, counted: t.live[sideOptimum] && t.live[sidePublic] && id >= t.floor}
		t.events[id] = ev
		t.order = append(t.order, ev)
	}
	if ev.settled || ev.at[side] != 0 {
		return
	}
	ev.at[side] = ns
	if !ev.counted {
		return
	}
	t.seen[side]++
	if ev.at[1-side] != 0 {
		t.matchLocked(ev)
	}
}

// expireLocked settles events older than benchMissAfter, counting a miss for the side that lacks them.
func (t *benchTracker) expireLocked(now int64) {
	n := 0
	for _, ev := range t.order {
		if now-ev.first < int64(benchMissAfter) {
			break
		}
		t.settleLocked(ev)
		n++
	}
	t.settled = append(t.settled, t.order[:n]...)
	t.order = t.order[n:]
	n = 0
	for _, ev := range t.settled {
		if now-ev.first < int64(benchForgetAfter) {
			break
		}
		delete(t.events, ev.id)
		n++
	}
	t.settled = t.settled[n:]
}

// setFloorLocked uncounts the pending events below floor, which public delivered before Optimum's first.
func (t *benchTracker) setFloorLocked(floor uint64) {
	t.floor = floor
	for _, ev := range t.order {
		if !ev.counted || ev.id >= floor {
			continue
		}
		ev.counted = false
		for side, at := range ev.at {
			if at != 0 {
				t.seen[side]--
			}
		}
	}
}

func (t *benchTracker) settleLocked(ev *benchEvent) {
	ev.settled = true
	if ev.counted {
		t.base++
	}
	for side := range ev.at {
		if ev.counted && ev.at[side] == 0 {
			t.missed[side]++
		}
	}
}

func (t *benchTracker) recordLag() {
	t.mu.Lock()
	t.lag++
	t.mu.Unlock()
}

func (t *benchTracker) matchLocked(ev *benchEvent) {
	deltaMs := float64(ev.at[sideOptimum]-ev.at[sidePublic]) / 1e6
	t.samples = append(t.samples, benchSample{
		Feed:      t.feed,
		Metro:     t.metro,
		Symbol:    t.symbol,
		EventID:   ev.id,
		OptimumNs: ev.at[sideOptimum],
		PublicNs:  ev.at[sidePublic],
		DeltaMs:   deltaMs,
		LeadMs:    -deltaMs,
	})
	if t.want > 0 && len(t.samples) >= t.want {
		t.once.Do(func() { close(t.done) })
	}
}

// summarize settles events older than benchMissAfter at end; younger unmatched ones were in flight.
func (t *benchTracker) summarize(label, optimumURL, publicURL string, elapsed time.Duration, end int64, optErr, pubErr error) benchSummary {
	t.mu.Lock()
	t.expireLocked(end)
	samples := slices.Clone(t.samples)
	s := benchSummary{
		Feed:          t.feed,
		Label:         label,
		Metro:         t.metro,
		Symbol:        t.symbol,
		OptimumURL:    optimumURL,
		PublicURL:     publicURL,
		Elapsed:       elapsed,
		Matched:       len(samples),
		OptimumTotal:  t.seen[sideOptimum],
		PublicTotal:   t.seen[sidePublic],
		OptimumMissed: t.missed[sideOptimum],
		PublicMissed:  t.missed[sidePublic],
		Settled:       t.base,
		OptimumLag:    t.lag,
		Samples:       samples,
	}
	t.mu.Unlock()
	if optErr != nil {
		s.OptimumErr = optErr.Error()
	}
	if pubErr != nil {
		s.PublicErr = pubErr.Error()
	}
	if len(samples) == 0 {
		return s
	}

	leads := make([]float64, len(samples))
	msgs := map[int64]bool{}
	var first, optLate, pubLate int
	for i, sample := range samples {
		leads[i] = sample.LeadMs
		msgs[sample.PublicNs] = true
		if sample.LeadMs > 0 {
			first++
		}
		if sample.LeadMs < -1000 {
			optLate++
		}
		if sample.LeadMs > 1000 {
			pubLate++
		}
	}
	slices.Sort(leads)

	n := float64(len(leads))
	s.PublicMsgs = len(msgs)
	s.MedianLeadMs = percentile(leads, 0.50)
	s.P95LeadMs = percentile(leads, 0.95)
	s.P05LeadMs = percentile(leads, 0.05)
	s.FirstPct = 100 * float64(first) / n
	s.OptimumLatePct = 100 * float64(optLate) / n
	s.PublicLatePct = 100 * float64(pubLate) / n
	s.Sparkline = leadSparkline(leads, 21)
	return s
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	idx := p * float64(len(sorted)-1)
	lo := int(math.Floor(idx))
	hi := int(math.Ceil(idx))
	if lo == hi {
		return sorted[lo]
	}
	frac := idx - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}

// sparkLegend labels leadSparkline's span; the edge bins also hold the leads clamped beyond it.
const sparkLegend = "≤-200ms %s ≥+400ms"

// leadSparkline bins lead values (ms) into buckets spanning [-200ms, +400ms] using Unicode blocks.
func leadSparkline(leads []float64, bins int) string {
	if len(leads) == 0 || bins < 1 {
		return ""
	}
	const minMs, maxMs = -200.0, 400.0
	counts := make([]int, bins)
	maxCount := 0
	for _, v := range leads {
		norm := (v - minMs) / (maxMs - minMs)
		idx := int(math.Floor(norm * float64(bins)))
		idx = max(0, min(bins-1, idx))
		counts[idx]++
		if counts[idx] > maxCount {
			maxCount = counts[idx]
		}
	}
	blocks := []rune("▁▂▃▄▅▆▇█")
	var b strings.Builder
	for _, c := range counts {
		if c == 0 || maxCount == 0 {
			b.WriteRune('▁')
			continue
		}
		level := int(math.Round(float64(c) / float64(maxCount) * float64(len(blocks)-1)))
		level = max(0, min(len(blocks)-1, level))
		b.WriteRune(blocks[level])
	}
	return b.String()
}

// renderBar draws a horizontal bar up to width cells proportional to value/maxVal.
func renderBar(value, maxVal float64, width int) string {
	if width <= 0 || maxVal <= 0 || value <= 0 {
		return strings.Repeat(" ", max(0, width))
	}
	ratio := min(1.0, value/maxVal)
	eighths := int(math.Round(ratio * float64(width*8)))
	full := eighths / 8
	rem := eighths % 8
	partials := []rune{' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'}

	var b strings.Builder
	b.WriteString(strings.Repeat("█", full))
	used := full
	if rem > 0 && used < width {
		b.WriteRune(partials[rem])
		used++
	}
	if used < width {
		b.WriteString(strings.Repeat(" ", width-used))
	}
	return b.String()
}
