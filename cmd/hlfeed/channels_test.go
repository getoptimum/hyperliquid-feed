package main

import (
	"fmt"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

func TestChannelsMBO(t *testing.T) {
	h := newHarness(t, "-feed", "mbo-hip4", "-mode", "channels", "-replay=false", "-channels", "l4BookUpdates,trades,l2Book,bbo", "-depth", "1")
	d := btc(653240, "#653240")
	d.PriceExponent, d.QtyExponent = -8, 0
	h.send(wire.PortRefdata, d)
	anchor := h.w[wire.PortMktdata].NextSeq()
	h.send(wire.PortMktdata, wire.Heartbeat{})
	h.send(wire.PortSnapshot,
		wire.SnapshotBegin{InstrumentID: 653240, AnchorSeq: anchor, TotalOrders: 2, SnapshotID: 1, Timestamp: 1_000_000},
		wire.SnapshotOrder{SnapshotID: 1, OrderID: 1, Side: wire.SideBid, Price: 25_000_000, Quantity: 10, EnterTimestamp: 1},
		wire.SnapshotOrder{SnapshotID: 1, OrderID: 2, Side: wire.SideAsk, Price: 30_000_000, Quantity: 5, EnterTimestamp: 2},
		wire.SnapshotEnd{InstrumentID: 653240, AnchorSeq: anchor, SnapshotID: 1})
	h.want(`{"type":"l4BookSnapshot","channel":"l4BookSnapshot","seq":1,"cursor":"0","data":{"chunk":0,"coins":["#653240"],"height":0,"isFinal":true,` +
		`"markets":[{"asks":[[null,"0.3","5.0",2]],"bids":[[null,"0.25","10.0",1]],"coin":"#653240"}],"scope":"coins","timestamp":1,"totalChunks":1}}`)
	h.send(wire.PortMktdata,
		wire.OrderAdd{InstrumentID: 653240, PerInstrumentSeq: 1, OrderID: 3, Side: wire.SideBid, Price: 26_000_000, Quantity: 4, EnterTimestamp: 7},
		wire.Trade{InstrumentID: 653240, TradeID: 9, TradePrice: 30_000_000, TradeQuantity: 2, AggressorSide: wire.AggressorBuy, SourceTimestamp: 8_000_000},
		wire.OrderExecute{InstrumentID: 653240, PerInstrumentSeq: 2, OrderID: 2, TradeID: 9, ExecPrice: 30_000_000, ExecQuantity: 2, AggressorSide: wire.AggressorBuy, Timestamp: 8_000_000},
		wire.OrderCancel{InstrumentID: 653240, PerInstrumentSeq: 3, OrderID: 1, Reason: wire.CancelVenueExpire, Timestamp: 9_000_000},
		wire.BatchBoundary{BatchID: 1251528809, BatchTime: 10_000_000})
	h.want(
		`{"type":"l4BookUpdates","channel":"l4BookUpdates","seq":1,"cursor":"0","data":{"diffs":[`+
			`{"type":"new","coin":"#653240","oid":3,"user":null,"side":"B","px":"0.26","sz":"4.0"},`+
			`{"type":"update","coin":"#653240","oid":2,"sz":"3.0"},`+
			`{"type":"remove","coin":"#653240","oid":1}],"height":1251528809,"timestamp":10}}`,
		`{"type":"trades","channel":"trades","seq":1,"cursor":"0","trades":[{"coin":"#653240","side":"B","px":"0.3","sz":"2.0","hash":null,"time":8,"tid":9,"users":null}]}`,
		`{"type":"l2Book","channel":"l2Book","seq":1,"cursor":"0","data":{"coin":"#653240","levels":[[{"px":"0.26","sz":"4.0","n":1}],[{"px":"0.3","sz":"3.0","n":1}]],"time":10}}`,
		`{"type":"bbo","channel":"bbo","seq":1,"cursor":"0","data":{"bbo":[{"px":"0.26","sz":"4.0","n":1},{"px":"0.3","sz":"3.0","n":1}],"coin":"#653240","time":10}}`,
	)
	// A lost frame: the book is untrustworthy until the next snapshot.
	h.w[wire.PortMktdata].Frame(wire.Heartbeat{})
	h.send(wire.PortMktdata, wire.BatchBoundary{BatchID: 1251528810})
	h.want(`{"type":"l4BookRecoveryUnavailable","channel":"l4BookRecoveryUnavailable","seq":1,"cursor":"0","data":{"coins":["#653240"],"reason":"resync","scope":"coins"}}`)
}

func TestChannelsTOB(t *testing.T) {
	h := newHarness(t, "-feed", "tob-hip4", "-mode", "channels", "-replay=false")
	d := btc(653241, "#653241")
	d.PriceExponent, d.QtyExponent = -8, 0
	h.send(wire.PortRefdata, d)
	h.send(wire.PortMktdata,
		wire.Trade{InstrumentID: 653241, TradeID: 5, TradePrice: 74_654_000, TradeQuantity: 5, AggressorSide: wire.AggressorSell, SourceTimestamp: 3_000_000},
		wire.Quote{
			InstrumentID: 653241, UpdateFlags: wire.QuoteBidUpdated | wire.QuoteAskGone, SourceTimestamp: 4_000_000,
			BidPrice: 72_000_000, BidQuantity: 7, BidSourceCount: 1,
		})
	h.want(
		`{"type":"bbo","channel":"bbo","seq":1,"cursor":"0","data":{"bbo":[{"px":"0.72","sz":"7.0","n":1},null],"coin":"#653241","time":4}}`,
		`{"type":"trades","channel":"trades","seq":1,"cursor":"0","trades":[{"coin":"#653241","side":"A","px":"0.74654","sz":"5.0","hash":null,"time":3,"tid":5,"users":null}]}`,
	)
}

func TestChannelsFlags(t *testing.T) {
	o, err := parseFlags([]string{"-metro", "cmh", "-key-file", "k", "-feed", "mbo,tob-hip4", "-mode", "channels", "-replay=false"}, nil)
	if err != nil || !o.chans["l4BookUpdates"] || !o.chans["trades"] || !o.chans["bbo"] || o.chans["l2Book"] {
		t.Fatalf("defaults: %v %v", o, err)
	}
	for _, args := range [][]string{
		{"-channels", "trades"},
		{"-mode", "channels", "-replay=false", "-channels", "l4Book"},
		{"-feed", "tob", "-mode", "channels", "-channels", "l2Book"}, // no MBO feed has books
		{"-feed", "tob-hip4", "-mode", "channels", "-channels", "trades,l4BookUpdates"},
	} {
		if _, err := parseFlags(append([]string{"-metro", "cmh", "-key-file", "k"}, args...), nil); err == nil {
			t.Errorf("%v accepted", args)
		}
	}
	for _, feeds := range []string{"tob-hip4", "mbo,tob", "mbo,tob-hip4"} { // TOB feeds keep trades and bbo; a mix keeps books
		chans := map[string]string{"tob-hip4": "bbo,trades", "mbo,tob": "l2Book,bbo", "mbo,tob-hip4": "l4BookUpdates,l2Book,bbo,trades"}[feeds]
		if _, err := parseFlags([]string{"-metro", "cmh", "-key-file", "k", "-feed", feeds, "-mode", "channels", "-channels", chans}, nil); err != nil {
			t.Errorf("-feed %s -channels %s: %v", feeds, chans, err)
		}
	}
	if got := hlNum(int64(100_000_000), -8); got != "1.0" {
		t.Errorf("hlNum 1 = %s", got)
	}
	if got := hlNum(uint64(12), 0); got != "12.0" {
		t.Errorf("hlNum 12 = %s", got)
	}
}

func hip4Def(id uint32, sym string) wire.InstrumentDefinition {
	d := btc(id, sym)
	d.PriceExponent, d.QtyExponent = -8, 0
	return d
}

// readyEmpty makes instrument id Ready from an empty snapshot.
func (h *harness) readyEmpty(id uint32) {
	anchor := h.w[wire.PortMktdata].NextSeq()
	h.send(wire.PortMktdata, wire.Heartbeat{})
	h.send(wire.PortSnapshot,
		wire.SnapshotBegin{InstrumentID: id, AnchorSeq: anchor, SnapshotID: id},
		wire.SnapshotEnd{InstrumentID: id, AnchorSeq: anchor, SnapshotID: id})
}

// With both feeds of a channel, trades come once (from MBO) and bbo once (from TOB).
func TestChannelsMBOAndTOBOfOneChannel(t *testing.T) {
	h := newHarness(t, "-feed", "mbo-hip4,tob-hip4", "-mode", "channels", "-replay=false")
	h.w = [wire.NumPorts]*wiretest.FrameWriter{
		wiretest.NewFrameWriter(3, wire.PortMktdata), wiretest.NewFrameWriter(3, wire.PortRefdata), wiretest.NewFrameWriter(3, wire.PortSnapshot),
	}
	tobMkt, tobRef := wiretest.NewFrameWriter(3, wire.PortMktdata), wiretest.NewFrameWriter(3, wire.PortRefdata)
	tobMkt.Magic, tobRef.Magic = wire.MagicTOB, wire.MagicTOB
	h.send(wire.PortRefdata, hip4Def(10, "#10"))
	h.p.frame(wire.MagicTOB, wire.PortRefdata, tobRef.Frame(hip4Def(10, "#10")))
	h.readyEmpty(10)
	h.out.Reset()
	tr := wire.Trade{InstrumentID: 10, TradeID: 1, TradePrice: 50_000_000, TradeQuantity: 1, AggressorSide: wire.AggressorBuy}
	h.send(wire.PortMktdata, wire.OrderAdd{InstrumentID: 10, PerInstrumentSeq: 1, OrderID: 1, Price: 40_000_000, Quantity: 2}, tr)
	h.p.frame(wire.MagicTOB, wire.PortMktdata, tobMkt.Frame(tr, wire.Quote{InstrumentID: 10, UpdateFlags: wire.QuoteBidUpdated | wire.QuoteAskGone, BidPrice: 45_000_000, BidQuantity: 3, BidSourceCount: 2}))
	h.send(wire.PortMktdata, wire.BatchBoundary{BatchID: 7})
	h.want(
		`{"type":"bbo","channel":"bbo","seq":1,"cursor":"0","data":{"bbo":[{"px":"0.45","sz":"3.0","n":2},null],"coin":"#10","time":0}}`,
		`{"type":"l4BookUpdates","channel":"l4BookUpdates","seq":1,"cursor":"0","data":{"diffs":[{"type":"new","coin":"#10","oid":1,"user":null,"side":"B","px":"0.4","sz":"2.0"}],"height":7,"timestamp":0}}`,
		`{"type":"trades","channel":"trades","seq":1,"cursor":"0","trades":[{"coin":"#10","side":"B","px":"0.5","sz":"1.0","hash":null,"time":0,"tid":1,"users":null}]}`,
	)
}

// A recovery supersedes the block's queued diffs: none may follow the new snapshot.
func TestChannelsRecoveryDropsQueuedDiffs(t *testing.T) {
	h := newHarness(t, "-feed", "mbo-hip4", "-mode", "channels", "-replay=false")
	h.send(wire.PortRefdata, hip4Def(10, "#10"))
	h.readyEmpty(10)
	h.send(wire.PortMktdata, wire.OrderAdd{InstrumentID: 10, PerInstrumentSeq: 1, OrderID: 3, Price: 40_000_000, Quantity: 2})
	h.w[wire.PortMktdata].Frame(wire.OrderCancel{InstrumentID: 10, PerInstrumentSeq: 2, OrderID: 3}) // lost
	h.out.Reset()
	h.readyEmpty(10)
	h.send(wire.PortMktdata, wire.BatchBoundary{BatchID: 5})
	h.want(
		`{"type":"l4BookRecoveryUnavailable","channel":"l4BookRecoveryUnavailable","seq":1,"cursor":"0","data":{"coins":["#10"],"reason":"resync","scope":"coins"}}`,
		`{"type":"l4BookSnapshot","channel":"l4BookSnapshot","seq":2,"cursor":"0","data":{"chunk":0,"coins":["#10"],"height":0,"isFinal":true,"markets":[{"asks":[],"bids":[],"coin":"#10"}],"scope":"coins","timestamp":0,"totalChunks":1}}`,
	)
}

// Outcomes appear every few minutes, so a book can be ready before its definition: its snapshot waits for it.
func TestChannelsSnapshotWaitsForDefinition(t *testing.T) {
	h := newHarness(t, "-feed", "mbo-hip4", "-mode", "channels", "-replay=false")
	h.readyEmpty(10)
	h.want()
	h.send(wire.PortRefdata, hip4Def(10, "#10"))
	h.want(`{"type":"l4BookSnapshot","channel":"l4BookSnapshot","seq":1,"cursor":"0","data":{"chunk":0,"coins":["#10"],"height":0,"isFinal":true,"markets":[{"asks":[],"bids":[],"coin":"#10"}],"scope":"coins","timestamp":0,"totalChunks":1}}`)
	h.send(wire.PortRefdata, hip4Def(10, "#10"))
	h.want()
}

// Channels' blocks interleave: one channel's boundary must not drop another's pending bbo.
func TestChannelsBoundaryKeepsOtherChannels(t *testing.T) {
	h := newHarness(t, "-feed", "mbo,mbo-hip4", "-mode", "channels", "-replay=false", "-channels", "bbo")
	h.cm().tobCh[1] = true // as if tob were listed too: channel 1 prints no bbo from its book
	h.w = [wire.NumPorts]*wiretest.FrameWriter{
		wiretest.NewFrameWriter(3, wire.PortMktdata), wiretest.NewFrameWriter(3, wire.PortRefdata), wiretest.NewFrameWriter(3, wire.PortSnapshot),
	}
	h.send(wire.PortRefdata, hip4Def(10, "#10"))
	h.readyEmpty(10)
	h.out.Reset()
	h.send(wire.PortMktdata, wire.OrderAdd{InstrumentID: 10, PerInstrumentSeq: 1, OrderID: 1, Price: 40_000_000, Quantity: 2})
	h.cm().Boundary(1, wire.BatchBoundary{BatchID: 99}) // channel 1's block ends first
	h.send(wire.PortMktdata, wire.BatchBoundary{BatchID: 7})
	h.want(`{"type":"bbo","channel":"bbo","seq":1,"cursor":"0","data":{"bbo":[{"px":"0.4","sz":"2.0","n":1},null],"coin":"#10","time":0}}`)
}

func (h *harness) cm() *channelMode { return h.p.cm }

// Without l4BookUpdates, a book that becomes ready still prints its l2Book at the next block.
func TestChannelsL2AfterReady(t *testing.T) {
	h := newHarness(t, "-feed", "mbo-hip4", "-mode", "channels", "-replay=false", "-channels", "l2Book")
	h.send(wire.PortRefdata, hip4Def(10, "#10"))
	h.readyEmpty(10)
	h.send(wire.PortMktdata, wire.BatchBoundary{BatchID: 3})
	h.want(`{"type":"l2Book","channel":"l2Book","seq":1,"cursor":"0","data":{"coin":"#10","levels":[[],[]],"time":0}}`)
}

// With -replay, trades replayed from before hlfeed started are not printed; later ones are.
func TestChannelsSkipsReplayedTrades(t *testing.T) {
	h := newHarness(t, "-feed", "tob-hip4", "-mode", "channels")
	d := hip4Def(10, "#10")
	h.send(wire.PortRefdata, d)
	const since = uint64(1_700_000_000_000_000_000)
	h.cm().since = since
	h.send(wire.PortMktdata,
		wire.Trade{InstrumentID: 10, TradeID: 1, TradePrice: 50_000_000, TradeQuantity: 1, SourceTimestamp: since - 1},
		wire.Trade{InstrumentID: 10, TradeID: 2, TradePrice: 50_000_000, TradeQuantity: 1, SourceTimestamp: since})
	h.want(fmt.Sprintf(`{"type":"trades","channel":"trades","seq":1,"cursor":"0","trades":[{"coin":"#10","side":"B","px":"0.5","sz":"1.0","hash":null,"time":%d,"tid":2,"users":null}]}`, since/1e6))
}
