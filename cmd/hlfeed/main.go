// Command hlfeed prints the Hyperliquid feeds as JSON lines: every decoded message (events mode) or
// order books rebuilt from snapshots and deltas (book mode). docs/json.md describes the output.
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
	feed, metro, keyFile, mode string
	depth                      int
	symbols                    map[string]bool
}

func parseFlags(args []string, stderr io.Writer) (*options, error) {
	fs := flag.NewFlagSet("hlfeed", flag.ContinueOnError)
	fs.SetOutput(stderr)
	o := &options{}
	var symbols string
	fs.StringVar(&o.feed, "feed", "mbo", "feed: mbo (market by order) or tob (top of book)")
	fs.StringVar(&o.metro, "metro", "", "endpoint metro: nrt, iad, cmh or lhr (required)")
	fs.StringVar(&o.keyFile, "key-file", "", "file holding the feed key (required)")
	fs.StringVar(&o.mode, "mode", "events", "events (every message) or book (rebuilt books, mbo only)")
	fs.IntVar(&o.depth, "depth", 10, "price levels per side in book mode")
	fs.StringVar(&symbols, "symbols", "", "comma-separated symbols to print, e.g. BTC,ETH (default all)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	switch {
	case fs.NArg() > 0:
		return nil, fmt.Errorf("unexpected argument %q (symbols go in -symbols)", fs.Arg(0))
	case o.metro == "" || o.keyFile == "":
		return nil, errors.New("-metro and -key-file are required")
	case o.mode != "events" && o.mode != "book":
		return nil, fmt.Errorf("-mode %q: want events or book", o.mode)
	case o.mode == "book" && o.feed != "mbo":
		return nil, errors.New("-mode book needs -feed mbo")
	case o.depth < 1:
		return nil, errors.New("-depth must be at least 1")
	}
	if symbols != "" {
		o.symbols = map[string]bool{}
		for s := range strings.SplitSeq(symbols, ",") {
			o.symbols[strings.TrimSpace(s)] = true
		}
	}
	return o, nil
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	url, err := client.Endpoint(o.metro, o.feed)
	if err != nil {
		return err
	}
	key, err := client.ReadKeyFile(o.keyFile)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	out := bufio.NewWriter(stdout)
	defer func() { _ = out.Flush() }()
	p := newPrinter(o, out, log)
	var st client.Stats
	log.Info("subscribing", "url", url, "mode", o.mode)
	err = client.Subscribe(ctx, client.Options{
		URL: url, Key: key, Stats: &st, Logger: log,
		OnFrame: func(port wire.Port, frame []byte) error {
			p.frame(port, frame)
			return out.Flush()
		},
	})
	log.Info("stopped", "messages", st.Messages.Load(), "frames", st.Frames.Load(),
		"malformed_messages", st.Malformed.Load(), "malformed_frames", p.malformed,
		"notices", st.Notices.Load(), "late_frames", st.Late.Load(), "reconnects", st.Reconnects.Load())
	return err
}
