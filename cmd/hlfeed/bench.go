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
	defaultKeyRelPath  = ".config/hlfeed.key"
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
	fs.StringVar(&o.metro, "metro", "", "endpoint metro: nrt, iad or cmh (required)")
	fs.StringVar(&o.keyFile, "key-file", defaultKeyFilePath(), "file holding the feed key")
	fs.StringVar(&o.symbol, "symbol", "", "symbol to match on the feeds of its kind: native, or xyz: for -xyz feeds (default BTC and xyz:TSLA)")
	fs.IntVar(&o.samples, "samples", 200, "matched trades (blocks for rh) per feed before stopping (0 = run for -duration)")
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
	case o.symbol != "" && !slices.ContainsFunc(o.feeds, func(f string) bool { return benchSymbol(f, o.symbol) == o.symbol }):
		return nil, fmt.Errorf("-symbol %q matches none of the feeds %q", o.symbol, feeds)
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
	urls := make([]string, len(o.feeds))
	for i, feed := range o.feeds {
		if urls[i], err = benchOptimumURL(o.metro, feed); err != nil {
			return err
		}
	}
	key, err := client.ReadKeyFile(o.keyFile)
	if err != nil {
		return err
	}
	return bench(ctx, o, urls, key, stdout, stderr)
}

// bench races o.feeds[i] on urls[i] in turn. A fatal key error stops it, but finished feeds are still reported.
func bench(ctx context.Context, o *benchOptions, urls []string, key string, stdout, stderr io.Writer) error {
	log := slog.New(slog.NewTextHandler(stderr, nil))
	summaries := make([]benchSummary, 0, len(o.feeds))
	var fatal error
	for i, url := range urls {
		feed := o.feeds[i]
		if ctx.Err() != nil {
			break
		}
		metro, symbol := o.metro, benchSymbol(feed, o.symbol)
		log.Info("benchmarking", "step", fmt.Sprintf("%d/%d", i+1, len(o.feeds)),
			"feed", feed, "metro", metro, "symbol", symbol, "samples", o.samples, "max_duration", o.duration)

		var summary benchSummary
		var err error
		if feed == feedRH {
			summary, err = raceRobinhood(ctx, url, o.rhPublicURL, key, metro, o.samples, o.duration)
		} else {
			summary, err = raceHyperliquid(ctx, feed, url, o.hlPublicURL, key, metro, symbol, o.samples, o.duration, log)
		}
		if err != nil {
			fatal = fmt.Errorf("feed %s: %w", feed, err)
			break
		}
		summaries = append(summaries, summary)
	}

	// A failed write must not cost the terminal report, nor leave it pointing at a missing file.
	var htmlErr, rawErr error
	htmlPath, rawPath := o.htmlPath, o.rawPath
	if htmlPath != "" {
		if err := writeBenchHTML(htmlPath, summaries); err != nil {
			htmlErr, htmlPath = fmt.Errorf("write html report: %w", err), ""
		}
	}
	if rawPath != "" {
		if err := writeBenchRaw(rawPath, summaries); err != nil {
			rawErr, rawPath = fmt.Errorf("write raw data: %w", err), ""
		}
	}
	writeBenchReport(stdout, summaries, o.brief, htmlPath, rawPath)
	return errors.Join(fatal, htmlErr, rawErr, benchErr(summaries))
}

// benchErr fails the run for each race that lost a connection before matching anything.
func benchErr(summaries []benchSummary) error {
	var errs []error
	for i := range summaries {
		s := &summaries[i]
		if s.Matched == 0 && (s.OptimumErr != "" || s.PublicErr != "") {
			errs = append(errs, fmt.Errorf("feed %s: no matched events (%s)", s.Feed, sideErrs(s)))
		}
	}
	return errors.Join(errs...)
}

func benchOptimumURL(metro, feed string) (string, error) {
	if feed == feedRH {
		if _, err := client.Endpoint(metro, "tob"); err != nil {
			return "", err
		}
		return "wss://turbo-" + metro + ".getoptimum.io/" + feedRH, nil
	}
	return client.Endpoint(metro, feed)
}

func benchSymbol(feed, override string) string {
	if feed == feedRH {
		return ""
	}
	xyz := strings.HasSuffix(feed, "-xyz")
	if override != "" && strings.HasPrefix(override, "xyz:") == xyz {
		return override
	}
	if xyz {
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
	tracker := newBenchTracker(feed, metro, symbol, samples)
	magic := wire.MagicMBO
	if client.IsTOB(feed) {
		magic = wire.MagicTOB
	}
	symbolsByID := map[instKey]string{}
	var stats client.Stats
	start := time.Now()

	optErr, pubErr := raceSides(ctx, duration, tracker.done,
		func(ctx context.Context) error {
			ctx, fail := context.WithCancelCause(ctx)
			defer fail(nil)
			err := client.Subscribe(ctx, client.Options{
				URL: optURL, Key: key, Stats: &stats, Logger: slog.New(failFastHandler{log.Handler(), fail}),
				// Holding a frame for a gap would delay its arrival stamp; the tracker drops repeats itself.
				ReorderWait: -1,
				OnFrame: func(port wire.Port, frame []byte) error {
					if port == wire.PortSnapshot {
						return nil
					}
					// Malformed frames are skipped: a decode fault must not stop the race.
					recordOptimumTrades(magic, frame, time.Now().UnixNano(), symbol, symbolsByID, tracker)
					return nil
				},
			})
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return err
		},
		func(ctx context.Context) error { return readHLPublicTrades(ctx, pubURL, symbol, tracker) },
	)
	for range stats.Notices.Load() {
		tracker.recordLag()
	}
	if isFatalAuthErr(optErr) {
		return benchSummary{}, optErr
	}
	return tracker.summarize(benchLabel(feed), optURL, pubURL, time.Since(start), time.Now().UnixNano(), optErr, pubErr), nil
}

// failFastHandler ends the Optimum side at its first lost session, as on rh: Subscribe would retry it
// and give the reason only in this Warn record.
type failFastHandler struct {
	slog.Handler
	fail context.CancelCauseFunc
}

func (h failFastHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn {
		r.Attrs(func(a slog.Attr) bool {
			err, ok := a.Value.Any().(error)
			if ok {
				h.fail(err)
			}
			return !ok
		})
	}
	return h.Handler.Handle(ctx, r)
}

// raceSides runs both readers until duration, done, or ctx ends. A reader that fails ends the race so a
// dead side cannot skew it; only such failures are returned, not the cancellation that follows.
func raceSides(
	ctx context.Context,
	duration time.Duration,
	done <-chan struct{},
	optimum, public func(context.Context) error,
) (optErr, pubErr error) {
	ctx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	go func() {
		select {
		case <-done:
			cancel()
		case <-ctx.Done():
		}
	}()
	var wg sync.WaitGroup
	side := func(read func(context.Context) error, errp *error) {
		wg.Go(func() {
			if err := read(ctx); ctx.Err() == nil {
				*errp = err
				cancel()
			}
		})
	}
	side(optimum, &optErr)
	side(public, &pubErr)
	wg.Wait()
	return optErr, pubErr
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
				sym := wire.Text(d.Symbol[:])
				symbolsByID[instKey{h.ChannelID, d.InstrumentID}] = sym
				if sym == symbol {
					tracker.markLive(sideOptimum)
				}
			}
		case wire.TypeTrade:
			if tr, err := wire.DecodeTrade(msg); err == nil {
				// Until symbol's definition arrives, unknown trades may be its own: recording them keeps
				// public's later copies from counting as Optimum misses. HL trade IDs are global.
				sym, known := symbolsByID[instKey{h.ChannelID, tr.InstrumentID}]
				if sym == symbol || !known && !tracker.isLive(sideOptimum) {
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

// hlPingInterval keeps the public socket open: Hyperliquid closes one that sends nothing for 60 s.
var hlPingInterval = 50 * time.Second

// dialPublic offers permessage-deflate, which the Robinhood relay requires (HTTP 400 otherwise).
func dialPublic(ctx context.Context, pubURL string) (*websocket.Conn, error) {
	c, _, err := websocket.Dial(ctx, pubURL, &websocket.DialOptions{CompressionMode: websocket.CompressionNoContextTakeover})
	if err != nil {
		return nil, err
	}
	c.SetReadLimit(client.ReadLimit)
	return c, nil
}

func readHLPublicTrades(ctx context.Context, pubURL, symbol string, tracker *benchTracker) error {
	c, err := dialPublic(ctx, pubURL)
	if err != nil {
		return err
	}
	defer func() { _ = c.CloseNow() }()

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
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go pingHL(ctx, c, hlPingInterval)

	var trades []struct {
		TID uint64 `json:"tid"`
	}
	snapshot := true
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		var msg struct {
			Channel string          `json:"channel"`
			Data    json.RawMessage `json:"data"`
		}
		if json.Unmarshal(data, &msg) != nil {
			continue
		}
		if msg.Channel == "error" {
			return fmt.Errorf("subscribe %s: %s", symbol, msg.Data)
		}
		if msg.Channel != "trades" {
			continue
		}
		trades = trades[:0]
		if json.Unmarshal(msg.Data, &trades) == nil {
			for _, tr := range trades {
				if tr.TID != 0 {
					tracker.recordPublic(tr.TID, now)
				}
			}
		}
		// The first batch is recent history: recorded before going live, its trades stay uncounted.
		if snapshot {
			snapshot = false
			tracker.markLive(sidePublic)
		}
	}
}

func pingHL(ctx context.Context, c *websocket.Conn, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if c.Write(ctx, websocket.MessageText, []byte(`{"method":"ping"}`)) != nil {
				return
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
	tracker := newBenchTracker(feedRH, metro, "", samples)
	tracker.sequenced = true
	start := time.Now()
	optErr, pubErr := raceSides(ctx, duration, tracker.done,
		func(ctx context.Context) error {
			c, err := client.Dial(ctx, optURL, key)
			if err != nil {
				return err
			}
			defer func() { _ = c.CloseNow() }()
			tracker.markLive(sideOptimum)
			return readRHStream(ctx, c, tracker.recordOptimum, tracker.recordLag)
		},
		func(ctx context.Context) error {
			c, err := dialPublic(ctx, pubURL)
			if err != nil {
				return err
			}
			defer func() { _ = c.CloseNow() }()
			tracker.markLive(sidePublic)
			return readRHStream(ctx, c, tracker.recordPublic, nil)
		},
	)
	if isFatalAuthErr(optErr) {
		return benchSummary{}, optErr
	}
	return tracker.summarize(benchLabel(feedRH), optURL, pubURL, time.Since(start), time.Now().UnixNano(), optErr, pubErr), nil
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
