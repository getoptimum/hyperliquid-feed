package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/getoptimum/hyperliquid-feed/client"
	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

// harness feeds frames built with the test encoder to a printer and collects its JSON lines.
type harness struct {
	t     *testing.T
	p     *printer
	out   bytes.Buffer
	w     [wire.NumPorts]*wiretest.FrameWriter
	magic uint16
}

func newHarness(t *testing.T, args ...string) *harness {
	t.Helper()
	o, err := parseFlags(append([]string{"-metro", "cmh", "-key-file", "k"}, args...), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, magic: wire.MagicMBO}
	if client.IsTOB(o.feeds[0]) {
		h.magic = wire.MagicTOB
	}
	h.p = newPrinter(o, &h.out, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for p := range h.w {
		h.w[p] = wiretest.NewFrameWriter(1, wire.Port(p))
		h.w[p].Magic = h.magic
	}
	return h
}

func (h *harness) send(port wire.Port, msgs ...wire.Message) {
	h.p.frame(h.magic, port, h.w[port].Frame(msgs...))
}

func (h *harness) want(lines ...string) {
	h.t.Helper()
	got := strings.Split(strings.TrimSuffix(h.out.String(), "\n"), "\n")
	if h.out.Len() == 0 {
		got = nil
	}
	h.out.Reset()
	if strings.Join(got, "\n") != strings.Join(lines, "\n") {
		h.t.Fatalf("output\n got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(lines, "\n"))
	}
}

func btc(id uint32, sym string) wire.InstrumentDefinition {
	return wire.InstrumentDefinition{
		InstrumentID: id, SourceID: 1, Symbol: wiretest.Symbol(sym), Leg1: wiretest.Leg(sym), Leg2: wiretest.Leg("USDC"),
		PriceExponent: -1, QtyExponent: -5, TickSize: 1, LotSize: 1,
	}
}

func TestEventsMBO(t *testing.T) {
	h := newHarness(t)
	h.send(wire.PortMktdata, wire.OrderAdd{InstrumentID: 0, OrderID: 1, Price: 970005, Quantity: 1}) // no definition yet
	h.want()
	h.send(wire.PortRefdata, btc(0, "BTC"))
	h.send(wire.PortRefdata, btc(0, "BTC")) // repeated definitions print once
	reseq := btc(0, "BTC")
	reseq.ManifestSeq = 9 // another instrument changed
	h.send(wire.PortRefdata, reseq)
	h.want(`{"type":"instrument","channel":1,"symbol":"BTC","instrument_id":0,"leg1":"BTC","leg2":"USDC","price_exponent":-1,"qty_exponent":-5,"tick_size":"0.1","lot_size":"0.00001"}`)
	h.send(wire.PortMktdata,
		wire.OrderAdd{InstrumentID: 0, PerInstrumentSeq: 1, OrderID: 7, Side: wire.SideAsk, Price: 970005, Quantity: 150000, EnterTimestamp: 11},
		wire.OrderExecute{InstrumentID: 0, PerInstrumentSeq: 2, OrderID: 7, TradeID: 1 << 63, ExecPrice: 970005, ExecQuantity: 50000, AggressorSide: wire.AggressorBuy, Timestamp: 12},
		wire.Trade{InstrumentID: 0, TradeID: 1 << 63, TradePrice: 970005, TradeQuantity: 50000, AggressorSide: wire.AggressorBuy, SourceTimestamp: 12},
		wire.OrderCancel{InstrumentID: 0, PerInstrumentSeq: 3, OrderID: 7, Reason: wire.CancelUser, Timestamp: 13},
		wire.InstrumentReset{InstrumentID: 0, Reason: wire.ResetPublisherInconsistency, Timestamp: 14},
		wire.Heartbeat{ChannelID: 1},
		wire.BatchBoundary{BatchID: 42, BatchTime: 15},
	)
	h.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 0}) // snapshots are for book mode
	h.want(
		`{"type":"add","channel":1,"symbol":"BTC","instrument_id":0,"seq":1,"order_id":7,"side":"ask","price":"97000.5","qty":"1.50000","flags":0,"ts":11}`,
		`{"type":"execute","channel":1,"symbol":"BTC","instrument_id":0,"seq":2,"order_id":7,"trade_id":9223372036854775808,"price":"97000.5","qty":"0.50000","aggressor":"buy","full_fill":false,"ts":12}`,
		`{"type":"trade","channel":1,"symbol":"BTC","instrument_id":0,"trade_id":9223372036854775808,"price":"97000.5","qty":"0.50000","aggressor":"buy","ts":12}`,
		`{"type":"cancel","channel":1,"symbol":"BTC","instrument_id":0,"seq":3,"order_id":7,"reason":1,"ts":13}`,
		`{"type":"reset","channel":1,"symbol":"BTC","instrument_id":0,"reason":1,"ts":14}`,
		`{"type":"block","channel":1,"block":42,"ts":15}`,
	)
	h.p.frame(h.magic, wire.PortMktdata, []byte("junk"))
	if h.p.malformed != 1 {
		t.Fatalf("malformed %d", h.p.malformed)
	}
}

func TestEventsSymbolFilter(t *testing.T) {
	h := newHarness(t, "-symbols", "ETH")
	h.send(wire.PortRefdata, btc(0, "BTC"), btc(1, "ETH"))
	h.send(wire.PortMktdata, wire.Trade{InstrumentID: 0, TradePrice: 1}, wire.Trade{InstrumentID: 1, TradePrice: 2})
	h.want(
		`{"type":"instrument","channel":1,"symbol":"ETH","instrument_id":1,"leg1":"ETH","leg2":"USDC","price_exponent":-1,"qty_exponent":-5,"tick_size":"0.1","lot_size":"0.00001"}`,
		`{"type":"trade","channel":1,"symbol":"ETH","instrument_id":1,"trade_id":0,"price":"0.2","qty":"0.00000","aggressor":"unknown","ts":0}`,
	)
}

func TestEventsTOB(t *testing.T) {
	for _, feed := range []string{"tob", "tob-xyz"} {
		t.Run(feed, func(t *testing.T) { testEventsTOB(t, feed) })
	}
}

func testEventsTOB(t *testing.T, feed string) {
	t.Helper()
	h := newHarness(t, "-feed", feed)
	h.send(wire.PortRefdata, btc(0, "BTC"))
	h.out.Reset()
	h.send(wire.PortMktdata, wire.Quote{
		InstrumentID: 0, UpdateFlags: wire.QuoteBidUpdated | wire.QuoteAskGone, SourceTimestamp: 9,
		BidPrice: 970000, BidQuantity: 200000, BidSourceCount: 3,
	})
	h.want(`{"type":"quote","channel":1,"symbol":"BTC","instrument_id":0,"bid":{"price":"97000.0","qty":"2.00000","orders":3},"ask":null,"ts":9}`)
	h.p.frame(h.magic, wire.PortMktdata, wiretest.NewFrameWriter(1, wire.PortMktdata).Frame(wire.Heartbeat{})) // an MBO frame
	if h.p.malformed != 1 {
		t.Fatalf("malformed %d", h.p.malformed)
	}
}

func TestBookMode(t *testing.T) {
	h := newHarness(t, "-mode", "book", "-depth", "2", "-symbols", "BTC")
	h.send(wire.PortRefdata, btc(0, "BTC"), btc(1, "ETH"))
	anchor := h.w[wire.PortMktdata].NextSeq()
	h.send(wire.PortMktdata, wire.Heartbeat{})
	for _, id := range []uint32{0, 1} {
		h.send(wire.PortSnapshot,
			wire.SnapshotBegin{InstrumentID: id, AnchorSeq: anchor, TotalOrders: 3, SnapshotID: id + 1},
			wire.SnapshotOrder{SnapshotID: id + 1, OrderID: 1, Side: wire.SideBid, Price: 969990, Quantity: 100000},
			wire.SnapshotOrder{SnapshotID: id + 1, OrderID: 2, Side: wire.SideBid, Price: 969990, Quantity: 50000},
			wire.SnapshotOrder{SnapshotID: id + 1, OrderID: 3, Side: wire.SideAsk, Price: 970010, Quantity: 10000},
			wire.SnapshotEnd{InstrumentID: id, AnchorSeq: anchor, SnapshotID: id + 1})
	}
	h.want(`{"type":"status","channel":1,"symbol":"BTC","instrument_id":0,"status":"ready"}`)
	h.send(wire.PortMktdata,
		wire.OrderAdd{InstrumentID: 0, PerInstrumentSeq: 1, OrderID: 4, Side: wire.SideBid, Price: 969980, Quantity: 1},
		wire.OrderAdd{InstrumentID: 0, PerInstrumentSeq: 2, OrderID: 5, Side: wire.SideBid, Price: 969970, Quantity: 1},
		wire.OrderAdd{InstrumentID: 1, PerInstrumentSeq: 1, OrderID: 6, Side: wire.SideBid, Price: 1, Quantity: 1},
		wire.BatchBoundary{BatchID: 100, BatchTime: 5})
	h.want(`{"type":"book","channel":1,"symbol":"BTC","instrument_id":0,"block":100,"ts":5,` +
		`"bids":[{"price":"96999.0","qty":"1.50000","orders":2},{"price":"96998.0","qty":"0.00001","orders":1}],` +
		`"asks":[{"price":"97001.0","qty":"0.10000","orders":1}]}`)
	// A lost mktdata frame makes every book untrustworthy until the next snapshot.
	h.w[wire.PortMktdata].Frame(wire.Heartbeat{})
	h.send(wire.PortMktdata, wire.BatchBoundary{BatchID: 101})
	h.want(`{"type":"status","channel":1,"symbol":"BTC","instrument_id":0,"status":"resync"}`)
}

func TestBookModeReadyBeforeDefinition(t *testing.T) {
	h := newHarness(t, "-mode", "book")
	anchor := h.w[wire.PortMktdata].NextSeq()
	h.send(wire.PortMktdata, wire.Heartbeat{})
	h.send(wire.PortSnapshot,
		wire.SnapshotBegin{InstrumentID: 0, AnchorSeq: anchor, SnapshotID: 1},
		wire.SnapshotEnd{InstrumentID: 0, AnchorSeq: anchor, SnapshotID: 1})
	h.want()
	h.send(wire.PortRefdata, btc(0, "BTC"))
	h.want(`{"type":"status","channel":1,"symbol":"BTC","instrument_id":0,"status":"ready"}`)
	h.send(wire.PortRefdata, btc(0, "BTC")) // definitions repeat
	h.want()
}

func TestHelpIsNotAFailure(t *testing.T) {
	err := run(context.Background(), []string{"-h"}, io.Discard, io.Discard)
	if !errors.Is(err, flag.ErrHelp) || failed(err) {
		t.Fatalf("run(-h) = %v, failed %v", err, failed(err))
	}
	if !failed(errors.New("x")) || failed(context.Canceled) || failed(nil) {
		t.Fatal("failed misclassifies")
	}
}

func TestEventsCountsShortMessages(t *testing.T) {
	h := newHarness(t)
	h.send(wire.PortRefdata, btc(0, "BTC"))
	h.out.Reset()
	types := []uint8{
		wire.TypeOrderAdd, wire.TypeOrderCancel, wire.TypeOrderExecute, wire.TypeTrade,
		wire.TypeQuote, wire.TypeInstrumentReset, wire.TypeBatchBoundary,
	}
	for _, typ := range types {
		msg := make([]byte, wire.MsgHeaderLen)
		msg[0], msg[1] = typ, wire.MsgHeaderLen
		h.p.event(1, typ, msg)
	}
	h.want()
	if h.p.malformed != len(types) {
		t.Fatalf("malformed %d, want %d", h.p.malformed, len(types))
	}
}

func TestSide(t *testing.T) {
	if side(wire.SideBid) != "bid" || side(wire.SideAsk) != "ask" || side(2) != "unknown" {
		t.Fatal("side misnames a value")
	}
}

func TestParseFlags(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-metro", "cmh"},
		{"-metro", "cmh", "-key-file", "k", "-mode", "depth"},
		{"-metro", "cmh", "-key-file", "k", "-mode", "book", "-feed", "tob"},
		{"-metro", "cmh", "-key-file", "k", "-mode", "book", "-feed", "tob-xyz"},
		{"-metro", "cmh", "-key-file", "k", "-mode", "book", "-feed", "mbo,tob"},
		{"-metro", "cmh", "-key-file", "k", "-feed", "mbo,mbo"},
		{"-metro", "cmh", "-key-file", "k", "-feed", "mbo,"},
		{"-metro", "cmh", "-key-file", "k", "-depth", "0"},
		{"-metro", "cmh", "-key-file", "k", "-mode", "book", "BTC"},
	} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Errorf("%q accepted", args)
		}
	}
	o, err := parseFlags([]string{"-metro", "cmh", "-key-file", "k", "-mode", "book", "-feed", "mbo, mbo-xyz"}, io.Discard)
	if err != nil || !slices.Equal(o.feeds, []string{"mbo", "mbo-xyz"}) {
		t.Fatalf("parseFlags = %v, %v", o, err)
	}
	if err := run(context.Background(), []string{"-metro", "cmh", "-key-file", "k", "-feed", "mbo,l2"}, io.Discard, io.Discard); err == nil ||
		!strings.Contains(err.Error(), `"l2"`) {
		t.Fatalf("run with an unknown feed = %v", err)
	}
}

// syncBuffer lets the test read what hlfeed printed while it still runs.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) lines() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Split(strings.TrimSpace(s.b.String()), "\n")
}

// feedServer accepts the key "k" and sends each frame in its own message, or refuses with status.
func feedServer(t *testing.T, status int, frames ...[]byte) string {
	t.Helper()
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != 0 {
			http.Error(w, "refused", status)
			return
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{"bearer.k"}, CompressionMode: websocket.CompressionNoContextTakeover,
		})
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for _, f := range frames {
			port := wire.Port(f[len(f)-1])
			if c.Write(r.Context(), websocket.MessageBinary, wiretest.AppendContainer(nil, port, f[:len(f)-1])) != nil {
				return
			}
		}
		_, _, _ = c.Read(r.Context()) // until the client goes
	}))
	t.Cleanup(hs.Close)
	return "ws" + strings.TrimPrefix(hs.URL, "http")
}

// on tags a frame with its port for feedServer.
func on(port wire.Port, f []byte) []byte { return append(f, byte(port)) }

// hl-mbo still carries channel 2 when hl-mbo-xyz starts, so channel 2 arrives twice; hl-tob-xyz
// numbers its own frames. Each line must print once, from feeds served on three goroutines.
func TestStreamMergesFeeds(t *testing.T) {
	o, err := parseFlags([]string{"-metro", "cmh", "-key-file", "k", "-feed", "mbo,mbo-xyz,tob-xyz"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ref1, mkt1 := wiretest.NewFrameWriter(1, wire.PortRefdata), wiretest.NewFrameWriter(1, wire.PortMktdata)
	ref2, mkt2 := wiretest.NewFrameWriter(2, wire.PortRefdata), wiretest.NewFrameWriter(2, wire.PortMktdata)
	tobRef, tobMkt := wiretest.NewFrameWriter(2, wire.PortRefdata), wiretest.NewFrameWriter(2, wire.PortMktdata)
	tobRef.Magic, tobMkt.Magic = wire.MagicTOB, wire.MagicTOB
	tsla := btc(3, "xyz:TSLA")
	xyz := [][]byte{
		on(wire.PortRefdata, ref2.Frame(tsla)),
		on(wire.PortMktdata, mkt2.Frame(wire.Trade{InstrumentID: 3, TradeID: 1, TradePrice: 4000, TradeQuantity: 1})),
	}
	urls := []string{
		feedServer(t, 0, append([][]byte{
			on(wire.PortRefdata, ref1.Frame(btc(0, "BTC"))),
			on(wire.PortMktdata, mkt1.Frame(wire.Trade{InstrumentID: 0, TradeID: 2, TradePrice: 970000, TradeQuantity: 1})),
		}, xyz...)...),
		feedServer(t, 0, xyz...),
		feedServer(t, 0,
			on(wire.PortRefdata, tobRef.Frame(tsla)),
			on(wire.PortMktdata, tobMkt.Frame(wire.Quote{InstrumentID: 3, UpdateFlags: wire.QuoteBidUpdated | wire.QuoteAskGone, BidPrice: 3999, BidQuantity: 1}))),
	}
	want := []string{
		`{"type":"instrument","channel":1,"symbol":"BTC","instrument_id":0,"leg1":"BTC","leg2":"USDC","price_exponent":-1,"qty_exponent":-5,"tick_size":"0.1","lot_size":"0.00001"}`,
		`{"type":"instrument","channel":2,"symbol":"xyz:TSLA","instrument_id":3,"leg1":"xyz:TSLA","leg2":"USDC","price_exponent":-1,"qty_exponent":-5,"tick_size":"0.1","lot_size":"0.00001"}`,
		`{"type":"quote","channel":2,"symbol":"xyz:TSLA","instrument_id":3,"bid":{"price":"399.9","qty":"0.00001","orders":0},"ask":null,"ts":0}`,
		`{"type":"trade","channel":1,"symbol":"BTC","instrument_id":0,"trade_id":2,"price":"97000.0","qty":"0.00001","aggressor":"unknown","ts":0}`,
		`{"type":"trade","channel":2,"symbol":"xyz:TSLA","instrument_id":3,"trade_id":1,"price":"400.0","qty":"0.00001","aggressor":"unknown","ts":0}`,
	}
	streamWant(t, o, urls, want)
}

// streamWant runs stream until it printed len(want) lines, then a little longer so a duplicate
// would show, and compares the sorted lines with want.
func streamWant(t *testing.T, o *options, urls, want []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out syncBuffer
	done := make(chan error)
	go func() { done <- stream(ctx, o, urls, "k", &out, io.Discard) }()
	for len(out.lines()) < len(want) && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("stream = %v", err)
	}
	got := out.lines()
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("printed\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Book mode shares one book.Books between feeds; -race checks they never touch it at once.
func TestStreamBookModeMergesFeeds(t *testing.T) {
	o, err := parseFlags([]string{"-metro", "cmh", "-key-file", "k", "-mode", "book", "-feed", "mbo,mbo-xyz"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ref, mkt, snap := wiretest.NewFrameWriter(2, wire.PortRefdata), wiretest.NewFrameWriter(2, wire.PortMktdata),
		wiretest.NewFrameWriter(2, wire.PortSnapshot)
	anchor := mkt.NextSeq()
	xyz := [][]byte{
		on(wire.PortRefdata, ref.Frame(btc(3, "xyz:TSLA"))),
		on(wire.PortMktdata, mkt.Frame(wire.Heartbeat{})),
		on(wire.PortSnapshot, snap.Frame(
			wire.SnapshotBegin{InstrumentID: 3, AnchorSeq: anchor, TotalOrders: 1, SnapshotID: 1},
			wire.SnapshotOrder{SnapshotID: 1, OrderID: 1, Side: wire.SideBid, Price: 3999, Quantity: 1},
			wire.SnapshotEnd{InstrumentID: 3, AnchorSeq: anchor, SnapshotID: 1})),
		on(wire.PortMktdata, mkt.Frame(
			wire.OrderAdd{InstrumentID: 3, PerInstrumentSeq: 1, OrderID: 2, Side: wire.SideAsk, Price: 4001, Quantity: 1},
			wire.BatchBoundary{BatchID: 7, BatchTime: 8})),
	}
	want := []string{
		`{"type":"book","channel":2,"symbol":"xyz:TSLA","instrument_id":3,"block":7,"ts":8,` +
			`"bids":[{"price":"399.9","qty":"0.00001","orders":1}],"asks":[{"price":"400.1","qty":"0.00001","orders":1}]}`,
		`{"type":"status","channel":2,"symbol":"xyz:TSLA","instrument_id":3,"status":"ready"}`,
	}
	streamWant(t, o, []string{feedServer(t, 0, xyz...), feedServer(t, 0, xyz...)}, want)
}

func TestStreamNamesRefusedFeed(t *testing.T) {
	o, err := parseFlags([]string{"-metro", "cmh", "-key-file", "k", "-feed", "mbo,mbo-xyz"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	refused := feedServer(t, http.StatusUnauthorized)
	err = stream(ctx, o, []string{feedServer(t, 0), refused}, "k", io.Discard, io.Discard)
	if !errors.Is(err, client.ErrKeyRejected) || !failed(err) || !strings.HasPrefix(err.Error(), "feed mbo-xyz ("+refused+"): ") {
		t.Fatalf("stream = %v, want ErrKeyRejected naming mbo-xyz", err)
	}
}
