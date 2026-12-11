// Command hlfeed prints the Hyperliquid feeds as JSON lines: every decoded message (events mode),
// order books rebuilt from snapshots and deltas (book mode), or typed channel messages such as
// l4BookUpdates and bbo (channels mode). docs/json.md and docs/channels.md describe the output.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"github.com/getoptimum/hyperliquid-feed/client"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second Ctrl-C kills hlfeed even if a write to stdout blocks
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if failed(err) {
		fmt.Fprintln(os.Stderr, "hlfeed:", err)
		os.Exit(1)
	}
}

// failed reports whether err should end hlfeed with status 1: not for Ctrl-C or -h.
func failed(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, flag.ErrHelp)
}

type options struct {
	feeds                []string
	metro, keyFile, mode string
	depth                int
	symbols              map[string]bool
	chans                map[string]bool // channels mode: the message types to print
	chansNamed           bool            // -channels was given, rather than defaulted from the feeds
	replay               bool
}

// channelTypes are the message types channels mode can print.
var channelTypes = []string{"l4BookUpdates", "trades", "l2Book", "bbo"}

func parseFlags(args []string, stderr io.Writer) (*options, error) {
	fs := flag.NewFlagSet("hlfeed", flag.ContinueOnError)
	fs.SetOutput(stderr)
	o := &options{}
	var feeds, symbols, chans string
	fs.StringVar(&feeds, "feed", "mbo", "comma-separated feeds: mbo or tob (Hyperliquid, channel 1), "+
		"mbo-xyz or tob-xyz (trade.xyz, channel 2), mbo-hip4 or tob-hip4 (HIP-4 outcome markets, channel 3; early access)")
	fs.StringVar(&o.metro, "metro", "", "endpoint metro: nrt, iad or cmh (required; lhr is not generally available, and region-locked keys must include London to use it)")
	fs.StringVar(&o.keyFile, "key-file", "", "file holding the feed key (required)")
	fs.StringVar(&o.mode, "mode", "events", "events (every message), book (rebuilt books, MBO feeds only) or channels (typed JSON messages: l4BookUpdates, trades, l2Book, bbo)")
	fs.BoolVar(&o.replay, "replay", true, "ask the relay for the feed's recent messages on connect, so books and instruments are ready at once")
	fs.IntVar(&o.depth, "depth", 10, "price levels per side in book mode and channels l2Book")
	fs.StringVar(&chans, "channels", "", "channels mode: comma-separated message types of "+strings.Join(channelTypes, ", ")+
		" (default l4BookUpdates,trades for MBO feeds, bbo,trades for TOB feeds; l2Book and bbo of an MBO feed come from its rebuilt books)")
	fs.StringVar(&symbols, "symbols", "", "comma-separated symbols to print, e.g. BTC,ETH (default all)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	for f := range strings.SplitSeq(feeds, ",") {
		f = strings.TrimSpace(f)
		if f == "" || slices.Contains(o.feeds, f) {
			return nil, fmt.Errorf("-feed %q: want distinct feeds separated by commas", feeds)
		}
		o.feeds = append(o.feeds, f)
	}
	switch {
	case fs.NArg() > 0:
		return nil, fmt.Errorf("unexpected argument %q (symbols go in -symbols)", fs.Arg(0))
	case o.metro == "" || o.keyFile == "":
		return nil, errors.New("-metro and -key-file are required")
	case o.mode != "events" && o.mode != "book" && o.mode != "channels":
		return nil, fmt.Errorf("-mode %q: want events, book or channels", o.mode)
	case chans != "" && o.mode != "channels":
		return nil, errors.New("-channels needs -mode channels")
	case o.mode == "book" && slices.ContainsFunc(o.feeds, client.IsTOB):
		return nil, errors.New("-mode book needs MBO feeds only (mbo, mbo-xyz, mbo-hip4)")
	case o.depth < 1:
		return nil, errors.New("-depth must be at least 1")
	}
	if o.mode == "channels" {
		sel, err := channelSelection(chans, o.feeds)
		if err != nil {
			return nil, err
		}
		o.chans = sel
		o.chansNamed = chans != ""
	}
	if symbols != "" {
		o.symbols = map[string]bool{}
		for s := range strings.SplitSeq(symbols, ",") {
			o.symbols[strings.TrimSpace(s)] = true
		}
	}
	return o, nil
}

// channelSelection parses -channels, defaulting by the feeds' kinds.
func channelSelection(v string, feeds []string) (map[string]bool, error) {
	sel := map[string]bool{}
	if v == "" {
		sel["trades"] = true
		for _, f := range feeds {
			if client.IsTOB(f) {
				sel["bbo"] = true
			} else {
				sel["l4BookUpdates"] = true
			}
		}
		return sel, nil
	}
	for t := range strings.SplitSeq(v, ",") {
		t = strings.TrimSpace(t)
		if !slices.Contains(channelTypes, t) {
			return nil, fmt.Errorf("-channels %q: want some of %s", v, strings.Join(channelTypes, ","))
		}
		sel[t] = true
	}
	// l4BookUpdates and l2Book come from rebuilt books, which only an MBO feed has; with a mix they cover its channels.
	if !slices.ContainsFunc(feeds, func(f string) bool { return !client.IsTOB(f) }) {
		for _, t := range []string{"l4BookUpdates", "l2Book"} {
			if sel[t] {
				return nil, fmt.Errorf("-channels %s needs an MBO feed in -feed", t)
			}
		}
	}
	return sel, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "bench" {
		return runBench(ctx, args[1:], stdout, stderr)
	}
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	urls := make([]string, len(o.feeds))
	for i, f := range o.feeds {
		if urls[i], err = client.Endpoint(o.metro, f); err != nil {
			return err
		}
	}
	key, err := client.ReadKeyFile(o.keyFile)
	if err != nil {
		return err
	}
	return stream(ctx, o, urls, key, stdout, stderr)
}

// stream subscribes to urls[i] for o.feeds[i] and prints every feed through one printer.
func stream(ctx context.Context, o *options, urls []string, key string, stdout, stderr io.Writer) error {
	log := slog.New(slog.NewTextHandler(stderr, nil))
	out := bufio.NewWriter(stdout)
	defer func() { _ = out.Flush() }()
	p := newPrinter(o, out, log)
	stats := make([]client.Stats, len(o.feeds))
	subs := make([]client.Options, len(o.feeds))
	for i, f := range o.feeds {
		magic := wire.MagicMBO
		if client.IsTOB(f) {
			magic = wire.MagicTOB
		}
		log.Info("subscribing", "url", urls[i], "mode", o.mode)
		subs[i] = client.Options{
			URL: urls[i], Key: key, Stats: &stats[i], Logger: log, Replay: o.replay,
			OnFrame: func(port wire.Port, frame []byte) error {
				p.frame(magic, port, frame)
				return out.Flush()
			},
		}
	}
	err := client.SubscribeAll(ctx, subs...)
	for i := range stats {
		st := &stats[i]
		log.Info("stopped", "feed", o.feeds[i], "messages", st.Messages.Load(), "frames", st.Frames.Load(),
			"malformed_messages", st.Malformed.Load(), "notices", st.Notices.Load(), "late_frames", st.Late.Load(),
			"duplicate_frames", st.Duplicates.Load(), "reconnects", st.Reconnects.Load())
	}
	log.Info("printed", "malformed_frames", p.malformed)
	if fe, ok := errors.AsType[*client.FeedError](err); ok {
		return fmt.Errorf("feed %s (%s): %w", o.feeds[slices.Index(urls, fe.URL)], fe.URL, fe.Err)
	}
	return err
}
