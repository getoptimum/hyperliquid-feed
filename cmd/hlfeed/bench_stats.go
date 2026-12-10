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
	OptimumTotal   int
	PublicTotal    int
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

// benchTracker pairs event arrivals from Optimum and the public feed on one host clock.
type benchTracker struct {
	feed    string
	metro   string
	symbol  string
	want    int
	done    chan struct{}
	once    sync.Once
	mu      sync.Mutex
	optimum map[uint64]int64
	public  map[uint64]int64
	matched map[uint64]bool
	samples []benchSample
	lag     int
}

func newBenchTracker(feed, metro, symbol string, want int) *benchTracker {
	return &benchTracker{
		feed:    feed,
		metro:   metro,
		symbol:  symbol,
		want:    want,
		done:    make(chan struct{}),
		optimum: map[uint64]int64{},
		public:  map[uint64]int64{},
		matched: map[uint64]bool{},
	}
}

func (t *benchTracker) recordOptimum(id uint64, ns int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.optimum[id]; ok {
		return
	}
	t.optimum[id] = ns
	t.tryMatchLocked(id)
}

func (t *benchTracker) recordPublic(id uint64, ns int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.public[id]; ok {
		return
	}
	t.public[id] = ns
	t.tryMatchLocked(id)
}

func (t *benchTracker) recordLag() {
	t.mu.Lock()
	t.lag++
	t.mu.Unlock()
}

func (t *benchTracker) tryMatchLocked(id uint64) {
	if t.matched[id] {
		return
	}
	optNs, okOpt := t.optimum[id]
	pubNs, okPub := t.public[id]
	if !okOpt || !okPub {
		return
	}
	t.matched[id] = true
	deltaMs := float64(optNs-pubNs) / 1e6
	t.samples = append(t.samples, benchSample{
		Feed:      t.feed,
		Metro:     t.metro,
		Symbol:    t.symbol,
		EventID:   id,
		OptimumNs: optNs,
		PublicNs:  pubNs,
		DeltaMs:   deltaMs,
		LeadMs:    -deltaMs,
	})
	if t.want > 0 && len(t.samples) >= t.want {
		t.once.Do(func() { close(t.done) })
	}
}

func (t *benchTracker) summarize(label, optimumURL, publicURL string, elapsed time.Duration, optErr, pubErr error) benchSummary {
	t.mu.Lock()
	samples := slices.Clone(t.samples)
	optTotal := len(t.optimum)
	pubTotal := len(t.public)
	lag := t.lag
	t.mu.Unlock()

	s := benchSummary{
		Feed:         t.feed,
		Label:        label,
		Metro:        t.metro,
		Symbol:       t.symbol,
		OptimumURL:   optimumURL,
		PublicURL:    publicURL,
		Elapsed:      elapsed,
		Matched:      len(samples),
		OptimumTotal: optTotal,
		PublicTotal:  pubTotal,
		OptimumLag:   lag,
		Samples:      samples,
	}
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
	var first, optLate, pubLate int
	for i, sample := range samples {
		leads[i] = sample.LeadMs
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

// leadSparkline bins lead values (ms) into 21 buckets spanning [-200ms, +400ms] using Unicode blocks.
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
