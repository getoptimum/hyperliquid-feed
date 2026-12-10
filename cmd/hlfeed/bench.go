package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/getoptimum/hyperliquid-feed/client"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

const (
	defaultHLPublicURL = "wss://api.hyperliquid.xyz/ws"
	defaultRHPublicURL = "wss://feed.mainnet.chain.robinhood.com"
	defaultKeyRelPath  = ".config/optimum-feed.key"
	feedRH             = "rh"
)

type benchOptions struct {
	feeds       []string
	metro       string
	keyFile     string
	symbol      string
	samples     int
	duration    time.Duration
	brief       bool
	htmlPath    string
	rawPath     string
	hlPublicURL string
	rhPublicURL string
}

func defaultKeyFilePath() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, defaultKeyRelPath)
}

func parseBenchFlags(args []string, stderr io.Writer) (*benchOptions, error) {
	fs := flag.NewFlagSet("hlfeed bench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	o := &benchOptions{
		hlPublicURL: defaultHLPublicURL,
		rhPublicURL: defaultRHPublicURL,
	}
	var feeds string
	fs.StringVar(&feeds, "feed", "tob", "comma-separated feeds to benchmark: tob, tob-xyz, mbo, mbo-xyz, rh")
	fs.StringVar(&o.metro, "metro", "", "endpoint metro: nrt, iad or cmh (required; rh uses nrt)")
	fs.StringVar(&o.keyFile, "key-file", defaultKeyFilePath(), "file holding the feed key")
	fs.StringVar(&o.symbol, "symbol", "", "Hyperliquid symbol to match (default BTC for native, xyz:TSLA for xyz)")
	fs.IntVar(&o.samples, "samples", 200, "matched events per feed before stopping (0 = run for -duration)")
	fs.DurationVar(&o.duration, "duration", 2*time.Minute, "maximum time to run per feed")
	fs.BoolVar(&o.brief, "brief", false, "print one compact summary line per feed")
	fs.StringVar(&o.htmlPath, "html", "", "write a self-contained HTML report to this path")
	fs.StringVar(&o.rawPath, "raw", "", "write raw matched events as JSON lines (.jsonl or .jsonl.gz)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	validFeeds := []string{"tob", "tob-xyz", "mbo", "mbo-xyz", feedRH}
	for f := range strings.SplitSeq(feeds, ",") {
		f = strings.TrimSpace(f)
		if f == "" || slices.Contains(o.feeds, f) || !slices.Contains(validFeeds, f) {
			return nil, fmt.Errorf("-feed %q: want distinct feeds from tob, tob-xyz, mbo, mbo-xyz, %s", feeds, feedRH)
		}
		o.feeds = append(o.feeds, f)
	}
	switch {
	case fs.NArg() > 0:
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case o.metro == "":
		return nil, errors.New("-metro is required (nrt, iad, or cmh)")
	case o.keyFile == "":
		return nil, errors.New("-key-file is required")
	case o.samples < 0:
		return nil, errors.New("-samples must be at least 0")
	case o.duration <= 0:
		return nil, errors.New("-duration must be positive")
	case o.samples == 0 && o.duration <= 0:
		return nil, errors.New("set -samples or -duration")
	}
	return o, nil
}

func runBench(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, err := parseBenchFlags(args, stderr)
	if err != nil {
		return err
	}
	key, err := client.ReadKeyFile(o.keyFile)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	summaries := make([]benchSummary, 0, len(o.feeds))

	for i, feed := range o.feeds {
		if ctx.Err() != nil {
			break
		}
		metro := o.metro
		if feed == feedRH {
			metro = "nrt"
		}
		optURL, err := benchOptimumURL(metro, feed)
		if err != nil {
			return err
		}
		symbol := benchSymbol(feed, o.symbol)
		log.Info("benchmarking", "step", fmt.Sprintf("%d/%d", i+1, len(o.feeds)),
			"feed", feed, "metro", metro, "symbol", symbol, "samples", o.samples, "max_duration", o.duration)

		var summary benchSummary
		if feed == feedRH {
			summary, err = raceRobinhood(ctx, optURL, o.rhPublicURL, key, metro, o.samples, o.duration)
		} else {
			summary, err = raceHyperliquid(ctx, feed, optURL, o.hlPublicURL, key, metro, symbol, o.samples, o.duration, log)
		}
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		summaries = append(summaries, summary)
	}

	if o.htmlPath != "" {
		if err := writeBenchHTML(o.htmlPath, summaries); err != nil {
			return fmt.Errorf("write html report: %w", err)
		}
	}
	if o.rawPath != "" {
		if err := writeBenchRaw(o.rawPath, summaries); err != nil {
			return fmt.Errorf("write raw data: %w", err)
		}
	}
	writeBenchReport(stdout, summaries, o.brief, o.htmlPath, o.rawPath)
	return nil
}

func benchOptimumURL(metro, feed string) (string, error) {
	if feed == feedRH {
		if metro != "nrt" {
			return "", fmt.Errorf("robinhood chain feed is served from nrt, got %q", metro)
		}
		return "wss://turbo-nrt.getoptimum.io/" + feedRH, nil
	}
	return client.Endpoint(metro, feed)
}

func benchSymbol(feed, override string) string {
	if feed == feedRH {
		return ""
	}
	if override != "" {
		return override
	}
	if strings.HasSuffix(feed, "-xyz") {
		return "xyz:TSLA"
	}
	return "BTC"
}

func benchLabel(feed string) string {
	switch feed {
	case "tob":
		return "Hyperliquid TOB"
	case "tob-xyz":
		return "HIP-3 TOB"
	case "mbo":
		return "Hyperliquid MBO"
	case "mbo-xyz":
		return "HIP-3 MBO"
	case feedRH:
		return "Robinhood Chain"
	default:
		return feed
	}
}

func raceHyperliquid(
	ctx context.Context,
	feed, optURL, pubURL, key, metro, symbol string,
	samples int,
	duration time.Duration,
	log *slog.Logger,
) (benchSummary, error) {
	raceCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	tracker := newBenchTracker(feed, metro, symbol, samples)
	go func() {
		select {
		case <-tracker.done:
			cancel()
		case <-raceCtx.Done():
		}
	}()

	magic := wire.MagicMBO
	if client.IsTOB(feed) {
		magic = wire.MagicTOB
	}

	var (
		wg          sync.WaitGroup
		optErr      error
		pubErr      error
		start       = time.Now()
		symbolsByID = map[instKey]string{}
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		var stats client.Stats
		optErr = client.Subscribe(raceCtx, client.Options{
			URL: optURL, Key: key, Stats: &stats, Logger: log,
			OnFrame: func(port wire.Port, frame []byte) error {
				if port == wire.PortSnapshot {
					return nil
				}
				// Malformed frames are skipped: a decode fault must not stop the race.
				recordOptimumTrades(magic, frame, time.Now().UnixNano(), symbol, symbolsByID, tracker)
				return nil
			},
		})
		if stats.Notices.Load() > 0 {
			for range stats.Notices.Load() {
				tracker.recordLag()
			}
		}
	}()

	go func() {
		defer wg.Done()
		pubErr = readHLPublicTrades(raceCtx, pubURL, symbol, tracker)
	}()

	wg.Wait()
	elapsed := time.Since(start)
	if isFatalAuthErr(optErr) {
		return benchSummary{}, optErr
	}
	return tracker.summarize(benchLabel(feed), optURL, pubURL, elapsed, optErr, pubErr), nil
}

// recordOptimumTrades decodes one Optimum frame and records matching trades.
// Decode faults return early so a bad frame cannot stop the race.
func recordOptimumTrades(
	magic uint16,
	frame []byte,
	now int64,
	symbol string,
	symbolsByID map[instKey]string,
	tracker *benchTracker,
) {
	h, body, err := wire.ParseFrameAs(magic, frame)
	if err != nil {
		return
	}
	for len(body) > 0 {
		typ, msg, rest, err := wire.NextMessage(body)
		if err != nil {
			return
		}
		body = rest
		switch typ {
		case wire.TypeInstrumentDefinition:
			if d, err := wire.DecodeInstrumentDefinition(msg); err == nil {
				symbolsByID[instKey{h.ChannelID, d.InstrumentID}] = wire.Text(d.Symbol[:])
			}
		case wire.TypeTrade:
			if tr, err := wire.DecodeTrade(msg); err == nil {
				if symbolsByID[instKey{h.ChannelID, tr.InstrumentID}] == symbol {
					tracker.recordOptimum(tr.TradeID, now)
				}
			}
		}
	}
}

func isFatalAuthErr(err error) bool {
	return errors.Is(err, client.ErrKeyRejected) ||
		errors.Is(err, client.ErrInvalidKey) ||
		errors.Is(err, client.ErrCompressionRequired) ||
		errors.Is(err, client.ErrNotSelected)
}

func readHLPublicTrades(ctx context.Context, pubURL, symbol string, tracker *benchTracker) error {
	c, _, err := websocket.Dial(ctx, pubURL, nil)
	if err != nil {
		return err
	}
	defer func() { _ = c.CloseNow() }()
	c.SetReadLimit(client.ReadLimit)

	sub, err := json.Marshal(map[string]any{
		"method": "subscribe",
		"subscription": map[string]string{
			"type": "trades",
			"coin": symbol,
		},
	})
	if err != nil {
		return err
	}
	if err := c.Write(ctx, websocket.MessageText, sub); err != nil {
		return err
	}

	var env struct {
		Data []struct {
			TID uint64 `json:"tid"`
		} `json:"data"`
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		env.Data = env.Data[:0]
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		for _, tr := range env.Data {
			if tr.TID != 0 {
				tracker.recordPublic(tr.TID, now)
			}
		}
	}
}

func raceRobinhood(
	ctx context.Context,
	optURL, pubURL, key, metro string,
	samples int,
	duration time.Duration,
) (benchSummary, error) {
	raceCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	tracker := newBenchTracker(feedRH, metro, "", samples)
	go func() {
		select {
		case <-tracker.done:
			cancel()
		case <-raceCtx.Done():
		}
	}()

	var (
		wg     sync.WaitGroup
		optErr error
		pubErr error
		start  = time.Now()
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		c, err := client.Dial(raceCtx, optURL, key)
		if err != nil {
			optErr = err
			return
		}
		defer func() { _ = c.CloseNow() }()
		optErr = readRHStream(raceCtx, c, tracker.recordOptimum, tracker.recordLag)
	}()
	go func() {
		defer wg.Done()
		c, _, err := websocket.Dial(raceCtx, pubURL, nil)
		if err != nil {
			pubErr = err
			return
		}
		defer func() { _ = c.CloseNow() }()
		c.SetReadLimit(client.ReadLimit)
		pubErr = readRHStream(raceCtx, c, tracker.recordPublic, nil)
	}()

	wg.Wait()
	elapsed := time.Since(start)
	if isFatalAuthErr(optErr) {
		return benchSummary{}, optErr
	}
	return tracker.summarize(benchLabel(feedRH), optURL, pubURL, elapsed, optErr, pubErr), nil
}

func readRHStream(ctx context.Context, c *websocket.Conn, record func(uint64, int64), onLag func()) error {
	var frame struct {
		Type     string `json:"type"`
		Messages []struct {
			SequenceNumber *uint64 `json:"sequenceNumber"`
		} `json:"messages"`
	}
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		frame.Type = ""
		frame.Messages = frame.Messages[:0]
		if json.Unmarshal(data, &frame) != nil {
			continue
		}
		if frame.Type == "lag" {
			if onLag != nil {
				onLag()
			}
			continue
		}
		for _, m := range frame.Messages {
			if m.SequenceNumber != nil {
				record(*m.SequenceNumber, now)
			}
		}
	}
}
