package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/getoptimum/hyperliquid-feed/client"
	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

func TestParseBenchFlags(t *testing.T) {
	o, err := parseBenchFlags([]string{"-metro", "iad", "-key-file", "/tmp/k", "-feed", "tob,tob-xyz,rh", "-samples", "50"}, io.Discard)
	if err != nil {
		t.Fatalf("parseBenchFlags: %v", err)
	}
	if len(o.feeds) != 3 || o.feeds[0] != "tob" || o.feeds[2] != "rh" {
		t.Fatalf("feeds = %v", o.feeds)
	}
	if o.metro != "iad" || o.samples != 50 {
		t.Fatalf("metro=%q samples=%d", o.metro, o.samples)
	}

	bad := [][]string{
		{"-key-file", "/tmp/k"}, // missing metro
		{"-metro", "iad", "-key-file", "/tmp/k", "-feed", "bogus"}, // bad feed
		{"-metro", "iad", "-key-file", "/tmp/k", "-feed", "tob,tob"},
		{"-metro", "iad", "-key-file", "/tmp/k", "-samples", "-1"},
		{"-metro", "iad", "-key-file", "/tmp/k", "-duration", "0s"},
		{"-metro", "iad", "-key-file", "/tmp/k", "extra"},
		{"-metro", "iad", "-key-file", "/tmp/k", "-feed", "tob", "-symbol", "xyz:NVDA"}, // no feed of its kind
	}
	for _, args := range bad {
		if _, err := parseBenchFlags(args, io.Discard); err == nil {
			t.Errorf("parseBenchFlags(%v) succeeded, want error", args)
		}
	}

	t.Setenv("HOME", "/home/u")
	if o, err := parseBenchFlags([]string{"-metro", "iad"}, io.Discard); err != nil || o.keyFile != "/home/u/.config/hlfeed.key" {
		t.Errorf("default key file = %v, %v; want the README's ~/.config/hlfeed.key", o, err)
	}
}

func TestBenchSymbolOverridesItsKindOnly(t *testing.T) {
	for _, c := range []struct{ feed, override, want string }{
		{"tob", "ETH", "ETH"},
		{"tob-xyz", "ETH", "xyz:TSLA"},
		{"mbo", "xyz:NVDA", "BTC"},
		{"mbo-xyz", "xyz:NVDA", "xyz:NVDA"},
	} {
		if got := benchSymbol(c.feed, c.override); got != c.want {
			t.Errorf("benchSymbol(%q, %q) = %q, want %q", c.feed, c.override, got, c.want)
		}
	}
}

// A bad metro must fail before any race runs, even when an earlier feed (rh) ignores it.
func TestRunBenchValidatesMetroFirst(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "k")
	if err := os.WriteFile(keyFile, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := runBench(ctx, []string{"-metro", "xyz", "-key-file", keyFile, "-feed", "rh,tob"}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "metro") {
		t.Fatalf("runBench = %v, want an unknown metro error", err)
	}
}

func TestBenchTrackerStats(t *testing.T) {
	tr := newBenchTracker("tob", "nrt", "BTC", 3)
	tr.markLive(sideOptimum)
	tr.markLive(sidePublic)
	// Optimum ahead by 100ms, 50ms, and behind by 10ms.
	tr.recordOptimum(1, 1_000_000_000)
	tr.recordPublic(1, 1_100_000_000)
	tr.recordOptimum(2, 2_000_000_000)
	tr.recordPublic(2, 2_050_000_000)
	tr.recordOptimum(3, 3_010_000_000)
	tr.recordPublic(3, 3_000_000_000)

	// Duplicate IDs are ignored.
	tr.recordOptimum(1, 9_999_999_999)
	tr.recordPublic(1, 9_999_999_999)

	select {
	case <-tr.done:
	default:
		t.Fatal("expected tracker.done to close at target sample count")
	}

	s := tr.summarize("Hyperliquid TOB", "wss://opt", "wss://pub", time.Second, 3_010_000_000, nil, nil)
	if s.Matched != 3 {
		t.Fatalf("matched = %d, want 3", s.Matched)
	}
	if math.Abs(s.MedianLeadMs-50.0) > 1e-6 {
		t.Fatalf("median = %v, want 50.0", s.MedianLeadMs)
	}
	if math.Abs(s.FirstPct-(200.0/3.0)) > 0.01 {
		t.Fatalf("firstPct = %v, want 66.67", s.FirstPct)
	}
	if len([]rune(s.Sparkline)) != 21 {
		t.Fatalf("sparkline runes = %d, want 21", len([]rune(s.Sparkline)))
	}
}

// Events first seen before both sides were live are neither matched nor counted.
func TestBenchTrackerWaitsForBothSides(t *testing.T) {
	tr := newBenchTracker("tob", "nrt", "BTC", 0)
	tr.recordPublic(1, 1_000)
	tr.markLive(sideOptimum)
	tr.markLive(sidePublic)
	tr.recordOptimum(1, 2_000)
	tr.recordOptimum(2, 3_000)
	tr.recordPublic(2, 4_000)
	s := tr.summarize("", "", "", 0, 5_000, nil, nil)
	if s.Matched != 1 || s.OptimumTotal != 1 || s.PublicTotal != 1 {
		t.Fatalf("matched %d optimum %d public %d, want 1 each", s.Matched, s.OptimumTotal, s.PublicTotal)
	}
}

// Unmatched events count as misses once older than benchMissAfter, and settled ones leave memory.
func TestBenchTrackerCoverage(t *testing.T) {
	const sec = int64(time.Second)
	tr := newBenchTracker("tob", "nrt", "BTC", 0)
	tr.markLive(sideOptimum)
	tr.markLive(sidePublic)
	tr.recordOptimum(1, 1*sec) // public never delivers it
	tr.recordPublic(2, 1*sec)  // Optimum never delivers it
	tr.recordOptimum(3, 2*sec)
	tr.recordPublic(3, 2*sec+1)
	tr.recordOptimum(4, 20*sec) // expires 1 to 3
	if len(tr.order) != 1 {
		t.Fatalf("pending events = %d, want 1", len(tr.order))
	}
	s := tr.summarize("", "", "", 0, 21*sec, nil, nil) // 4 is still in flight
	if s.Settled != 3 || s.OptimumMissed != 1 || s.PublicMissed != 1 || s.Matched != 1 {
		t.Fatalf("settled %d missed %d/%d matched %d, want 3, 1/1, 1", s.Settled, s.OptimumMissed, s.PublicMissed, s.Matched)
	}
	if math.Abs(s.OptimumPct()-200.0/3) > 0.01 {
		t.Fatalf("optimum coverage = %v, want 66.67", s.OptimumPct())
	}
	var out bytes.Buffer
	writeBenchReport(&out, []benchSummary{s}, false, "", "")
	if !strings.Contains(out.String(), "Optimum delivered 66.7%, public 66.7% of 3 events") {
		t.Fatalf("report lacks coverage:\n%s", out.String())
	}
}

// An event delivered after it settled is neither a new event nor a miss for the side that was first.
func TestBenchTrackerIgnoresLateArrivals(t *testing.T) {
	const sec = int64(time.Second)
	tr := newBenchTracker("tob", "nrt", "BTC", 0)
	tr.markLive(sideOptimum)
	tr.markLive(sidePublic)
	tr.recordPublic(1, 1*sec)
	tr.recordPublic(2, 12*sec) // settles 1 as an Optimum miss
	tr.recordOptimum(1, 12*sec)
	tr.recordPublic(3, 30*sec)
	s := tr.summarize("", "", "", 0, 40*sec, nil, nil)
	if s.Settled != 3 || s.OptimumMissed != 3 || s.PublicMissed != 0 || s.OptimumTotal != 0 {
		t.Fatalf("settled %d missed %d/%d optimum seen %d, want 3, 3/0, 0", s.Settled, s.OptimumMissed, s.PublicMissed, s.OptimumTotal)
	}
	tr.recordPublic(4, 1*sec+int64(benchForgetAfter))
	if len(tr.events) != 3 {
		t.Fatalf("remembered events = %d, want 3 once 1 is forgotten", len(tr.events))
	}
}

// On sequenced feeds, public's connect backlog from before Optimum's first ID is not counted.
func TestBenchTrackerSkipsSequencedBacklog(t *testing.T) {
	const sec = int64(time.Second)
	tr := newBenchTracker(feedRH, "nrt", "", 0)
	tr.sequenced = true
	tr.markLive(sideOptimum)
	tr.markLive(sidePublic)
	tr.recordPublic(5, 1*sec) // backlog, before Optimum's first
	tr.recordOptimum(7, 1*sec)
	tr.recordPublic(6, 1*sec) // backlog, after it
	tr.recordPublic(7, 2*sec)
	s := tr.summarize("", "", "", 0, 30*sec, nil, nil)
	if s.Matched != 1 || s.Settled != 1 || s.OptimumMissed != 0 || s.PublicTotal != 1 {
		t.Fatalf("matched %d settled %d optimum missed %d public seen %d, want 1, 1, 0, 1",
			s.Matched, s.Settled, s.OptimumMissed, s.PublicTotal)
	}
}

func TestBenchTrackerCountsPublicMessages(t *testing.T) {
	tr := newBenchTracker("tob", "nrt", "BTC", 0)
	tr.markLive(sideOptimum)
	tr.markLive(sidePublic)
	for id := range uint64(3) {
		tr.recordOptimum(id+1, 1_000)
		tr.recordPublic(id+1, 2_000+int64(id/2)) // 1 and 2 share one message
	}
	if s := tr.summarize("", "", "", 0, 3_000, nil, nil); s.Matched != 3 || s.PublicMsgs != 2 {
		t.Fatalf("matched %d in %d public msgs, want 3 in 2", s.Matched, s.PublicMsgs)
	}
}

func TestWriteBenchReports(t *testing.T) {
	summaries := []benchSummary{{
		Feed:           "tob",
		Label:          "Hyperliquid TOB",
		Metro:          "nrt",
		Symbol:         "BTC",
		Matched:        2,
		OptimumTotal:   2,
		PublicTotal:    2,
		MedianLeadMs:   120.5,
		P05LeadMs:      80.0,
		P95LeadMs:      150.0,
		FirstPct:       100.0,
		OptimumLatePct: 0.0,
		Sparkline:      strings.Repeat("▁", 21),
		Samples: []benchSample{
			{Feed: "tob", Metro: "nrt", Symbol: "BTC", EventID: 1, DeltaMs: -120.5, LeadMs: 120.5},
		},
	}}

	dir := t.TempDir()
	htmlPath := filepath.Join(dir, "report.html")
	rawPath := filepath.Join(dir, "raw.jsonl.gz")

	if err := writeBenchHTML(htmlPath, summaries); err != nil {
		t.Fatalf("writeBenchHTML: %v", err)
	}
	htmlBytes, err := os.ReadFile(htmlPath)
	if err != nil {
		t.Fatalf("read html: %v", err)
	}
	if !strings.Contains(string(htmlBytes), "Hyperliquid TOB") || !strings.Contains(string(htmlBytes), "120.5 ms") {
		t.Fatalf("unexpected html report:\n%s", htmlBytes)
	}

	if err := writeBenchRaw(rawPath, summaries); err != nil {
		t.Fatalf("writeBenchRaw: %v", err)
	}
	rawFile, err := os.Open(rawPath)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	defer func() { _ = rawFile.Close() }()
	gz, err := gzip.NewReader(rawFile)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	var sample benchSample
	if err := json.NewDecoder(gz).Decode(&sample); err != nil {
		t.Fatalf("decode raw sample: %v", err)
	}
	if sample.EventID != 1 || sample.LeadMs != 120.5 {
		t.Fatalf("raw sample = %+v", sample)
	}

	if !strings.Contains(string(htmlBytes), "≤-200 to ≥+400 ms") {
		t.Fatalf("html distribution lacks its span:\n%s", htmlBytes)
	}

	var full, brief bytes.Buffer
	writeBenchReport(&full, summaries, false, htmlPath, rawPath)
	if !strings.Contains(full.String(), "OPTIMUM FEED BENCHMARK") || !strings.Contains(full.String(), "+120.5ms") ||
		!strings.Contains(full.String(), "≤-200ms ▁") || strings.Contains(full.String(), "later  0  earlier") {
		t.Fatalf("unexpected full report:\n%s", full.String())
	}
	writeBenchReport(&brief, summaries, true, "", "")
	if !strings.Contains(brief.String(), "tob") || !strings.Contains(brief.String(), "+120.5 ms median") {
		t.Fatalf("unexpected brief report:\n%s", brief.String())
	}
}

// Errors of a race must reach every report, and a race that matched nothing because of one fails the run.
func TestBenchReportsSideErrors(t *testing.T) {
	summaries := []benchSummary{{Feed: "rh", Label: "Robinhood Chain", Metro: "nrt", PublicErr: "failed to dial: 400"}}
	dir := t.TempDir()
	htmlPath := filepath.Join(dir, "r.html")
	if err := writeBenchHTML(htmlPath, summaries); err != nil {
		t.Fatal(err)
	}
	htmlBytes, err := os.ReadFile(htmlPath)
	if err != nil {
		t.Fatal(err)
	}
	var full, brief bytes.Buffer
	writeBenchReport(&full, summaries, false, "", "")
	writeBenchReport(&brief, summaries, true, "", "")
	for name, out := range map[string]string{"html": string(htmlBytes), "full": full.String(), "brief": brief.String()} {
		if !strings.Contains(out, "failed to dial: 400") {
			t.Errorf("%s report lacks the public error:\n%s", name, out)
		}
	}
	if err := benchErr(summaries); err == nil || !strings.Contains(err.Error(), "failed to dial: 400") {
		t.Fatalf("benchErr = %v, want the public error", err)
	}
	summaries[0].Matched = 1
	if err := benchErr(summaries); err != nil {
		t.Fatalf("benchErr with matches = %v, want nil", err)
	}
}

func wsURL(srv *httptest.Server) string { return "ws" + strings.TrimPrefix(srv.URL, "http") }

// hlMocks serves an Optimum TOB feed and Hyperliquid's public trades feed. Once Optimum has sent BTC's
// definition, public answers the subscribe with a snapshot holding tid 100, then sends 101 and 102 after Optimum.
func hlMocks(t *testing.T) (optURL, pubURL string) {
	t.Helper()
	defSent, snapshotSent := make(chan struct{}), make(chan struct{})
	var defOnce, snapshotOnce sync.Once
	ref := wiretest.NewFrameWriter(1, wire.PortRefdata)
	ref.Magic = wire.MagicTOB
	mkt := wiretest.NewFrameWriter(1, wire.PortMktdata)
	mkt.Magic = wire.MagicTOB
	opt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{"bearer.k"}, CompressionMode: websocket.CompressionNoContextTakeover,
		})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		send := func(port wire.Port, frame []byte) bool {
			return c.Write(r.Context(), websocket.MessageBinary, wiretest.AppendContainer(nil, port, frame)) == nil
		}
		if !send(wire.PortRefdata, ref.Frame(btc(0, "BTC"))) {
			return
		}
		defOnce.Do(func() { close(defSent) })
		select {
		case <-snapshotSent:
		case <-r.Context().Done():
			return
		}
		time.Sleep(20 * time.Millisecond)
		if !send(wire.PortMktdata, mkt.Frame(
			wire.Trade{InstrumentID: 0, TradeID: 101, TradePrice: 600000, TradeQuantity: 10},
			wire.Trade{InstrumentID: 0, TradeID: 102, TradePrice: 600010, TradeQuantity: 20},
		)) {
			return
		}
		_, _, _ = c.Read(r.Context())
	}))
	t.Cleanup(opt.Close)

	pub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionNoContextTakeover})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		_, sub, err := c.Read(r.Context())
		if err != nil {
			return
		}
		if want := `{"method":"subscribe","subscription":{"coin":"BTC","type":"trades"}}`; string(sub) != want {
			t.Errorf("subscribe = %s, want %s", sub, want)
			return
		}
		select {
		case <-defSent:
		case <-r.Context().Done():
			return
		}
		time.Sleep(20 * time.Millisecond)
		for _, m := range []string{
			`{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"trades","coin":"BTC"}}}`,
			`{"channel":"trades","data":[{"coin":"BTC","tid":100}]}`,
		} {
			if c.Write(r.Context(), websocket.MessageText, []byte(m)) != nil {
				return
			}
		}
		snapshotOnce.Do(func() { close(snapshotSent) })
		time.Sleep(60 * time.Millisecond)
		payload := `{"channel":"trades","data":[{"coin":"BTC","tid":101},{"coin":"BTC","tid":102}]}`
		_ = c.Write(r.Context(), websocket.MessageText, []byte(payload))
		<-r.Context().Done()
	}))
	t.Cleanup(pub.Close)
	return wsURL(opt), wsURL(pub)
}

func TestRaceHyperliquidEndToEnd(t *testing.T) {
	optURL, pubURL := hlMocks(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	summary, err := raceHyperliquid(ctx, "tob", optURL, pubURL, "k", "iad", "BTC", 2, 5*time.Second, log)
	if err != nil {
		t.Fatalf("raceHyperliquid: %v", err)
	}
	if summary.Matched != 2 || summary.PublicTotal != 2 {
		t.Fatalf("matched %d public %d, want 2 and 2 (the snapshot is not a live arrival)", summary.Matched, summary.PublicTotal)
	}
	for _, s := range summary.Samples {
		if s.EventID == 100 {
			t.Fatalf("snapshot trade matched: %+v", s)
		}
	}
	if summary.MedianLeadMs <= 0 {
		t.Fatalf("median lead = %v ms, want > 0", summary.MedianLeadMs)
	}
}

// Subscribe retries a failed Optimum session, so the race must end on it and report why.
func TestRaceHyperliquidEndsWhenOptimumFails(t *testing.T) {
	_, pubURL := hlMocks(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	start := time.Now()
	summary, err := raceHyperliquid(context.Background(), "tob", feedServer(t, http.StatusBadGateway), pubURL, "k", "iad", "BTC", 2, 5*time.Second, log)
	if err != nil {
		t.Fatalf("raceHyperliquid: %v", err)
	}
	if time.Since(start) > 2*time.Second || !strings.Contains(summary.OptimumErr, "502") {
		t.Fatalf("race took %v with Optimum error %q, want an early end with the 502", time.Since(start), summary.OptimumErr)
	}
	if err := benchErr([]benchSummary{summary}); err == nil {
		t.Fatal("benchErr = nil, want the Optimum error")
	}
}

func TestHLPublicPings(t *testing.T) {
	old := hlPingInterval
	hlPingInterval = 10 * time.Millisecond
	t.Cleanup(func() { hlPingInterval = old })

	pinged := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for {
			_, msg, err := c.Read(r.Context())
			if err != nil {
				return
			}
			if string(msg) == `{"method":"ping"}` {
				close(pinged)
				<-r.Context().Done()
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		<-pinged
		cancel()
	}()
	_ = readHLPublicTrades(ctx, wsURL(srv), "BTC", newBenchTracker("tob", "iad", "BTC", 0))
	select {
	case <-pinged:
	default:
		t.Fatal("no ping sent to the public feed")
	}
}

// A later feed's key error must not discard the finished feed's report.
func TestBenchReportsFinishedFeedsOnFatalError(t *testing.T) {
	optURL, pubURL := hlMocks(t)
	o := &benchOptions{feeds: []string{"tob", "mbo"}, metro: "iad", samples: 2, duration: 5 * time.Second, hlPublicURL: pubURL}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out bytes.Buffer
	err := bench(ctx, o, []string{optURL, feedServer(t, http.StatusUnauthorized)}, "k", &out, io.Discard)
	if !errors.Is(err, client.ErrKeyRejected) {
		t.Fatalf("bench = %v, want ErrKeyRejected", err)
	}
	if !strings.Contains(out.String(), "Hyperliquid TOB (iad): Optimum led public") {
		t.Fatalf("finished feed not reported:\n%s", out.String())
	}
}

// rhServer serves Robinhood Chain frames after delay. Like the real relay, it answers HTTP 400 to a client
// that does not offer permessage-deflate. ready, if not nil, is closed once the socket is accepted.
func rhServer(t *testing.T, delay time.Duration, subproto string, ready chan struct{}, frames ...string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Sec-WebSocket-Extensions"), "permessage-deflate") {
			http.Error(w, "permessage-deflate required", http.StatusBadRequest)
			return
		}
		opts := &websocket.AcceptOptions{CompressionMode: websocket.CompressionNoContextTakeover}
		if subproto != "" {
			opts.Subprotocols = []string{subproto}
		}
		c, err := websocket.Accept(w, r, opts)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		if ready != nil {
			close(ready)
		}
		time.Sleep(delay)
		for _, f := range frames {
			if err := c.Write(r.Context(), websocket.MessageText, []byte(f)); err != nil {
				return
			}
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return wsURL(srv)
}

func TestRaceRobinhoodEndToEnd(t *testing.T) {
	block := `{"version":1,"messages":[{"sequenceNumber":10},{"sequenceNumber":11}]}`
	optURL := rhServer(t, 20*time.Millisecond, "bearer.k", nil, `{"type":"lag","missed":1}`, block)
	backlog := `{"version":1,"messages":[{"sequenceNumber":8},{"sequenceNumber":9}]}`
	pubURL := rhServer(t, 60*time.Millisecond, "", nil, backlog, block)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	summary, err := raceRobinhood(ctx, optURL, pubURL, "k", "nrt", 2, 5*time.Second)
	if err != nil {
		t.Fatalf("raceRobinhood: %v", err)
	}
	if summary.Matched != 2 || summary.PublicTotal != 2 || summary.OptimumLag != 1 || summary.PublicErr != "" {
		t.Fatalf("summary = matched %d public %d lag %d public error %q, want 2, 2 (no backlog), 1 and none",
			summary.Matched, summary.PublicTotal, summary.OptimumLag, summary.PublicErr)
	}
	if summary.MedianLeadMs <= 0 {
		t.Fatalf("median lead = %v ms, want > 0", summary.MedianLeadMs)
	}
}

// When one side's socket dies the race ends at once with that side's error instead of running on one-sided.
func TestRaceRobinhoodEndsWhenASideDies(t *testing.T) {
	optURL := rhServer(t, 0, "bearer.k", nil)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionNoContextTakeover})
		if err == nil {
			_ = c.Close(websocket.StatusGoingAway, "bye")
		}
	}))
	t.Cleanup(dead.Close)

	start := time.Now()
	summary, err := raceRobinhood(context.Background(), optURL, wsURL(dead), "k", "nrt", 2, 5*time.Second)
	if err != nil {
		t.Fatalf("raceRobinhood: %v", err)
	}
	if time.Since(start) > 2*time.Second || summary.PublicErr == "" || summary.OptimumErr != "" {
		t.Fatalf("race took %v with errors optimum %q public %q, want an early end with only the public error",
			time.Since(start), summary.OptimumErr, summary.PublicErr)
	}
}
