package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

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
	}
	for _, args := range bad {
		if _, err := parseBenchFlags(args, io.Discard); err == nil {
			t.Errorf("parseBenchFlags(%v) succeeded, want error", args)
		}
	}
}

func TestBenchTrackerStats(t *testing.T) {
	tr := newBenchTracker("tob", "nrt", "BTC", 3)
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

	s := tr.summarize("Hyperliquid TOB", "wss://opt", "wss://pub", time.Second, nil, nil)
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

	var full, brief bytes.Buffer
	writeBenchReport(&full, summaries, false, htmlPath, rawPath)
	if !strings.Contains(full.String(), "OPTIMUM FEED BENCHMARK") || !strings.Contains(full.String(), "+120.5ms") {
		t.Fatalf("unexpected full report:\n%s", full.String())
	}
	writeBenchReport(&brief, summaries, true, "", "")
	if !strings.Contains(brief.String(), "tob") || !strings.Contains(brief.String(), "+120.5 ms median") {
		t.Fatalf("unexpected brief report:\n%s", brief.String())
	}
}

func TestRaceHyperliquidEndToEnd(t *testing.T) {
	ref := wiretest.NewFrameWriter(1, wire.PortRefdata)
	ref.Magic = wire.MagicTOB
	mkt := wiretest.NewFrameWriter(1, wire.PortMktdata)
	mkt.Magic = wire.MagicTOB

	optMsgs := [][]byte{
		on(wire.PortRefdata, ref.Frame(btc(0, "BTC"))),
		on(wire.PortMktdata, mkt.Frame(
			wire.Trade{InstrumentID: 0, TradeID: 101, TradePrice: 600000, TradeQuantity: 10},
			wire.Trade{InstrumentID: 0, TradeID: 102, TradePrice: 600010, TradeQuantity: 20},
		)),
	}
	optURL := feedServer(t, 0, optMsgs...)

	pubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		if _, _, err := c.Read(r.Context()); err != nil {
			return
		}
		time.Sleep(25 * time.Millisecond)
		payload := `{"channel":"trades","data":[{"coin":"BTC","tid":101},{"coin":"BTC","tid":102}]}`
		_ = c.Write(r.Context(), websocket.MessageText, []byte(payload))
		<-r.Context().Done()
	}))
	t.Cleanup(pubSrv.Close)
	pubURL := "ws" + strings.TrimPrefix(pubSrv.URL, "http")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	summary, err := raceHyperliquid(ctx, "tob", optURL, pubURL, "k", "iad", "BTC", 2, 5*time.Second, log)
	if err != nil {
		t.Fatalf("raceHyperliquid: %v", err)
	}
	if summary.Matched != 2 {
		t.Fatalf("matched = %d, want 2", summary.Matched)
	}
	if summary.MedianLeadMs <= 0 {
		t.Fatalf("median lead = %v ms, want > 0", summary.MedianLeadMs)
	}
}

func TestRaceRobinhoodEndToEnd(t *testing.T) {
	rhServer := func(delay time.Duration, subproto string, frames []string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var opts *websocket.AcceptOptions
			if subproto != "" {
				opts = &websocket.AcceptOptions{
					Subprotocols:    []string{subproto},
					CompressionMode: websocket.CompressionNoContextTakeover,
				}
			}
			c, err := websocket.Accept(w, r, opts)
			if err != nil {
				return
			}
			defer func() { _ = c.CloseNow() }()
			if delay > 0 {
				time.Sleep(delay)
			}
			for _, f := range frames {
				if err := c.Write(r.Context(), websocket.MessageText, []byte(f)); err != nil {
					return
				}
			}
			<-r.Context().Done()
		}))
		t.Cleanup(srv.Close)
		return "ws" + strings.TrimPrefix(srv.URL, "http")
	}

	optURL := rhServer(0, "bearer.k", []string{
		`{"type":"lag","missed":1}`,
		`{"version":1,"messages":[{"sequenceNumber":10},{"sequenceNumber":11}]}`,
	})
	pubURL := rhServer(25*time.Millisecond, "", []string{
		`{"version":1,"messages":[{"sequenceNumber":10},{"sequenceNumber":11}]}`,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	summary, err := raceRobinhood(ctx, optURL, pubURL, "k", "nrt", 2, 5*time.Second)
	if err != nil {
		t.Fatalf("raceRobinhood: %v", err)
	}
	if summary.Matched != 2 || summary.OptimumLag != 1 {
		t.Fatalf("summary = matched %d lag %d, want 2 and 1", summary.Matched, summary.OptimumLag)
	}
	if summary.MedianLeadMs <= 0 {
		t.Fatalf("median lead = %v ms, want > 0", summary.MedianLeadMs)
	}
}
