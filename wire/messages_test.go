// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

// vec builds a wire vector from the documented offsets, independently of any encoder, so a layout
// slip in messages.go cannot be reproduced here by construction. Every field gets a distinct value.
type vec []byte

func newVec(typ uint8, n int) vec       { v := make(vec, n); v[0], v[1] = typ, byte(n); return v }
func (v vec) u8(off int, x uint8) vec   { v[off] = x; return v }
func (v vec) u16(off int, x uint16) vec { binary.LittleEndian.PutUint16(v[off:], x); return v }
func (v vec) u32(off int, x uint32) vec { binary.LittleEndian.PutUint32(v[off:], x); return v }
func (v vec) u64(off int, x uint64) vec { binary.LittleEndian.PutUint64(v[off:], x); return v }
func (v vec) str(off int, s string) vec { copy(v[off:], s); return v }

func handVectors() []struct {
	name string
	wire vec
	msg  wire.Message
} {
	var user [20]byte
	for i := range user {
		user[i] = byte(0xA0 + i)
	}
	return []struct {
		name string
		wire vec
		msg  wire.Message
	}{
		{
			"Heartbeat",
			newVec(0x01, 16).u8(4, 2).u64(8, 0x1111222233334444),
			wire.Heartbeat{ChannelID: 2, Timestamp: 0x1111222233334444},
		},
		{
			"InstrumentDefinition",
			newVec(0x02, 130).u32(4, 0x01020304).u16(8, 7).str(10, "xyz:TSLA").str(74, "TSLA").str(82, "USDC").
				u8(90, 5).u8(91, 0xFE).u8(92, 0xFD).u8(93, 1).u64(94, 0x0A).u64(102, 0x0B).u64(110, 0x0C).
				u64(118, 0x0D).u8(126, 1).u8(127, 2).u16(128, 0x3344),
			wire.InstrumentDefinition{
				InstrumentID: 0x01020304, SourceID: 7, Symbol: wiretest.Symbol("xyz:TSLA"), Leg1: wiretest.Leg("TSLA"), Leg2: wiretest.Leg("USDC"),
				AssetClass: 5, PriceExponent: -2, QtyExponent: -3, MarketModel: 1, TickSize: 0x0A, LotSize: 0x0B,
				ContractValue: 0x0C, Expiry: 0x0D, SettleType: 1, PriceBound: 2, ManifestSeq: 0x3344,
			},
		},
		{
			"Quote",
			newVec(0x03, 60).u32(4, 61).u16(8, 7).u8(10, 0x09).u64(12, 62).u64(20, 0xFFFFFFFFFFFFFF00).u64(28, 63).
				u64(36, 64).u64(44, 65).u16(52, 66).u16(54, 67).u32(56, 0x68696A6B),
			wire.Quote{
				InstrumentID: 61, SourceID: 7, UpdateFlags: 0x09, SourceTimestamp: 62, BidPrice: -256, BidQuantity: 63,
				AskPrice: 64, AskQuantity: 65, BidSourceCount: 66, AskSourceCount: 67, VenueUpdateID: 0x68696A6B,
			},
		},
		{
			"Trade",
			newVec(0x04, 52).u32(4, 11).u16(8, 1).u8(10, 2).u8(11, 4).u64(12, 13).u64(20, 0xFFFFFFFFFFFFFF00).
				u64(28, 15).u64(36, 16).u64(44, 17),
			wire.Trade{
				InstrumentID: 11, SourceID: 1, AggressorSide: 2, TradeFlags: 4, SourceTimestamp: 13, TradePrice: -256,
				TradeQuantity: 15, TradeID: 16, CumulativeVolume: 17,
			},
		},
		{
			"EndOfSession",
			newVec(0x06, 12).u64(4, 0x0102030405060708),
			wire.EndOfSession{Timestamp: 0x0102030405060708},
		},
		{
			"ManifestSummary",
			newVec(0x07, 24).u8(4, 2).u8(5, 1).u16(8, 0x0506).u32(12, 0x0708090A).u64(16, 0x0B0C),
			wire.ManifestSummary{ChannelID: 2, Valid: 1, ManifestSeq: 0x0506, InstrumentCount: 0x0708090A, Timestamp: 0x0B0C},
		},
		{
			"Liquidation",
			newVec(0x08, 48).u32(4, 21).u16(8, 1).u8(10, 3).u8(11, 1).u64(12, 22).u64(20, 23).str(28, string(user[:])),
			wire.Liquidation{
				InstrumentID: 21, SourceID: 1, LiquidationFlags: 3, Method: 1, TradeID: 22, MarkPrice: 23,
				LiquidatedUser: user,
			},
		},
		{
			"OrderAdd",
			newVec(0x10, 52).u32(4, 31).u16(8, 1).u8(10, 1).u8(11, 0x11).u32(12, 32).u64(16, 33).u64(24, 34).
				u64(32, 35).u64(40, 36),
			wire.OrderAdd{
				InstrumentID: 31, SourceID: 1, Side: 1, OrderFlags: 0x11, PerInstrumentSeq: 32, OrderID: 33,
				EnterTimestamp: 34, Price: 35, Quantity: 36,
			},
		},
		{
			"OrderCancel",
			newVec(0x11, 32).u32(4, 41).u16(8, 7).u8(10, 6).u32(12, 42).u64(16, 43).u64(24, 44),
			wire.OrderCancel{InstrumentID: 41, SourceID: 7, Reason: 6, PerInstrumentSeq: 42, OrderID: 43, Timestamp: 44},
		},
		{
			"OrderExecute",
			newVec(0x12, 56).u32(4, 51).u16(8, 1).u8(10, 2).u8(11, 3).u32(12, 52).u64(16, 53).u64(24, 54).
				u64(32, 55).u64(40, 56).u64(48, 57),
			wire.OrderExecute{
				InstrumentID: 51, SourceID: 1, AggressorSide: 2, ExecFlags: 3, PerInstrumentSeq: 52, OrderID: 53,
				TradeID: 54, Timestamp: 55, ExecPrice: 56, ExecQuantity: 57,
			},
		},
		{
			"BatchBoundary",
			newVec(0x13, 16).u32(4, 0xDEADBEEF).u64(8, 61),
			wire.BatchBoundary{BatchID: 0xDEADBEEF, BatchTime: 61},
		},
		{
			"InstrumentReset",
			newVec(0x14, 28).u32(4, 71).u8(8, 3).u64(12, 72).u64(20, 73),
			wire.InstrumentReset{InstrumentID: 71, Reason: 3, NewAnchorSeq: 72, Timestamp: 73},
		},
		{
			"SnapshotBegin",
			newVec(0x20, 36).u32(4, 81).u64(8, 82).u32(16, 83).u32(20, 84).u32(24, 85).u64(28, 86),
			wire.SnapshotBegin{InstrumentID: 81, AnchorSeq: 82, TotalOrders: 83, SnapshotID: 84, LastInstrumentSeq: 85, Timestamp: 86},
		},
		{
			"SnapshotOrder",
			newVec(0x21, 44).u32(4, 91).u64(8, 92).u8(16, 1).u8(17, 0x05).u64(20, 93).u64(28, 94).u64(36, 95),
			wire.SnapshotOrder{SnapshotID: 91, OrderID: 92, Side: 1, OrderFlags: 0x05, EnterTimestamp: 93, Price: 94, Quantity: 95},
		},
		{
			"SnapshotEnd",
			newVec(0x22, 20).u32(4, 101).u64(8, 102).u32(16, 103),
			wire.SnapshotEnd{InstrumentID: 101, AnchorSeq: 102, SnapshotID: 103},
		},
	}
}

func TestHandVectors(t *testing.T) {
	vs := handVectors()
	if len(vs) != 15 {
		t.Fatalf("want a vector per message type, have %d", len(vs))
	}
	for _, v := range vs {
		t.Run(v.name, func(t *testing.T) {
			if v.msg.Type() != v.wire[0] || wire.MessageLen(v.wire[0]) != len(v.wire) {
				t.Fatalf("type/len: %x vs %x/%d", v.msg.Type(), v.wire[0], len(v.wire))
			}
			got, err := wire.Decode(v.wire)
			if err != nil {
				t.Fatal(err)
			}
			if got != v.msg {
				t.Fatalf("decode:\n got %+v\nwant %+v", got, v.msg)
			}
			enc := wiretest.Append([]byte{0xEE}, v.msg)
			if enc[0] != 0xEE || !bytes.Equal(enc[1:], v.wire) {
				t.Fatalf("encode:\n got %x\nwant %x", enc[1:], []byte(v.wire))
			}
		})
	}
}

func TestDecodeAcceptsAppendedFields(t *testing.T) {
	// Later revisions may append fields; decoders must ignore the trailing bytes.
	for _, v := range handVectors() {
		long := append(append([]byte{}, v.wire...), 0xAB, 0xCD)
		long[1] += 2
		got, err := wire.Decode(long)
		if err != nil || got != v.msg {
			t.Errorf("%s: %v %+v", v.name, err, got)
		}
	}
}

func TestDecodeErrors(t *testing.T) {
	oa := wiretest.Append(nil, wire.OrderAdd{OrderID: 1})
	if _, err := wire.DecodeOrderAdd(oa[:wire.LenOrderAdd-1]); !errors.Is(err, wire.ErrMessageTruncated) {
		t.Errorf("short: %v", err)
	}
	if _, err := wire.DecodeOrderCancel(oa); !errors.Is(err, wire.ErrWrongType) {
		t.Errorf("wrong type: %v", err)
	}
	bad := append([]byte{}, oa...)
	bad[1] = 20
	if _, err := wire.DecodeOrderAdd(bad); !errors.Is(err, wire.ErrMessageLength) {
		t.Errorf("declared too short: %v", err)
	}
	// As NextMessage returns it: cut at its declared length.
	if _, err := wire.DecodeOrderAdd(bad[:20]); !errors.Is(err, wire.ErrMessageLength) {
		t.Errorf("declared too short, cut there: %v", err)
	}
	if m, err := wire.Decode([]byte{0x05, 4, 0, 0}); m != nil || err != nil {
		t.Errorf("reserved 0x05 should decode as unknown: %v %v", m, err)
	}
	if _, err := wire.Decode([]byte{0x10}); !errors.Is(err, wire.ErrMessageTruncated) {
		t.Errorf("tiny: %v", err)
	}
}

func TestDecodeZeroAlloc(t *testing.T) {
	vs := handVectors()
	for _, v := range vs {
		w := []byte(v.wire)
		n := testing.AllocsPerRun(100, func() {
			switch w[0] {
			case wire.TypeOrderAdd:
				_, _ = wire.DecodeOrderAdd(w)
			case wire.TypeOrderCancel:
				_, _ = wire.DecodeOrderCancel(w)
			case wire.TypeOrderExecute:
				_, _ = wire.DecodeOrderExecute(w)
			case wire.TypeTrade:
				_, _ = wire.DecodeTrade(w)
			case wire.TypeBatchBoundary:
				_, _ = wire.DecodeBatchBoundary(w)
			case wire.TypeSnapshotOrder:
				_, _ = wire.DecodeSnapshotOrder(w)
			case wire.TypeInstrumentDefinition:
				_, _ = wire.DecodeInstrumentDefinition(w)
			}
			_, _ = wire.DecodeOrderAdd(w[:3])
		})
		if n != 0 {
			t.Errorf("%s: %v allocs per decode", v.name, n)
		}
	}
}

func TestText(t *testing.T) {
	for in, want := range map[string]string{"BTC\x00\x00": "BTC", "full": "full", "ab\x00cd": "ab", "": ""} {
		if got := wire.Text([]byte(in)); got != want {
			t.Errorf("Text(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPortString(t *testing.T) {
	for p, s := range map[wire.Port]string{wire.PortMktdata: "mktdata", wire.PortRefdata: "refdata", wire.PortSnapshot: "snapshot", 9: "unknown"} {
		if p.String() != s {
			t.Errorf("%d: %s", p, p.String())
		}
	}
}
