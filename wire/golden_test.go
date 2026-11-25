// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

// testdata/golden is the format's cross-language contract (see NOTICE): the decoder must read it and
// the test encoder must reproduce it byte for byte. quote-v3.bin predates Venue Update ID, whose
// bytes it carries as 0, the value the feed sends.

type goldenManifest struct {
	Vectors []struct {
		File          string         `json:"file"`
		TypeID        string         `json:"type_id"`
		Size          int            `json:"size"`
		SchemaVersion int            `json:"schema_version"`
		FlagsOnWire   uint16         `json:"flags_on_wire"`
		Fields        map[string]any `json:"fields"`
	} `json:"vectors"`
}

func readGolden(t *testing.T) (man goldenManifest, read func(string) []byte) {
	t.Helper()
	dir := filepath.Join("..", "testdata", "golden")
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m goldenManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m, func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
}

// goldenCases maps each vector this feed carries to the struct its manifest fields describe and the
// port it travels on (which decides the on-wire snapshot flag).
var goldenCases = map[string]struct {
	msg    wire.Message
	port   wire.Port
	fields func(wire.Message) map[string]any
}{
	"quote-v3.bin": {
		msg: wire.Quote{
			InstrumentID: 1, SourceID: 2, UpdateFlags: 3, SourceTimestamp: 1700000000000000000,
			BidPrice: 9999500, BidQuantity: 12500, AskPrice: 10000500, AskQuantity: 7250, BidSourceCount: 3, AskSourceCount: 4,
		},
		port: wire.PortMktdata,
		fields: func(x wire.Message) map[string]any {
			m := x.(wire.Quote)
			return map[string]any{
				"instrument_id": m.InstrumentID, "source_id": m.SourceID, "update_flags": m.UpdateFlags,
				"source_timestamp_ns": m.SourceTimestamp, "bid_price": m.BidPrice, "bid_qty": m.BidQuantity,
				"ask_price": m.AskPrice, "ask_qty": m.AskQuantity, "bid_source_count": m.BidSourceCount,
				"ask_source_count": m.AskSourceCount,
			}
		},
	},
	"trade-v3.bin": {
		msg: wire.Trade{
			InstrumentID: 1, SourceID: 2, AggressorSide: 1, TradeFlags: 2, SourceTimestamp: 1700000000000000001,
			TradePrice: 10000000, TradeQuantity: 500, TradeID: 987654321, CumulativeVolume: 1000000,
		},
		port: wire.PortMktdata,
		fields: func(x wire.Message) map[string]any {
			m := x.(wire.Trade)
			return map[string]any{
				"instrument_id": m.InstrumentID, "source_id": m.SourceID, "aggressor_side": m.AggressorSide,
				"trade_flags": m.TradeFlags, "source_timestamp_ns": m.SourceTimestamp, "trade_price": m.TradePrice,
				"trade_qty": m.TradeQuantity, "trade_id": m.TradeID, "cumulative_volume": m.CumulativeVolume,
			}
		},
	},
	"instrument-definition-v3.bin": {
		msg: wire.InstrumentDefinition{
			InstrumentID: 1, SourceID: 2, Symbol: wiretest.Symbol("BTC-USDT"), Leg1: wiretest.Leg("BTC"), Leg2: wiretest.Leg("USDT"),
			AssetClass: 1, PriceExponent: -2, QtyExponent: -8, MarketModel: 1, TickSize: 1, LotSize: 1000,
			ManifestSeq: 9,
		},
		port: wire.PortRefdata,
		fields: func(x wire.Message) map[string]any {
			m := x.(wire.InstrumentDefinition)
			return map[string]any{
				"instrument_id": m.InstrumentID, "source_id": m.SourceID, "symbol": wire.Text(m.Symbol[:]),
				"leg1": wire.Text(m.Leg1[:]), "leg2": wire.Text(m.Leg2[:]), "asset_class": m.AssetClass,
				"price_exponent": m.PriceExponent, "qty_exponent": m.QtyExponent, "market_model": m.MarketModel,
				"tick_size": m.TickSize, "lot_size": m.LotSize, "contract_value": m.ContractValue,
				"expiry_ns": m.Expiry, "settle_type": m.SettleType, "price_bound": m.PriceBound,
				"manifest_seq": m.ManifestSeq,
			}
		},
	},
	"manifest-summary-v3.bin": {
		msg:  wire.ManifestSummary{ChannelID: 7, Valid: 1, ManifestSeq: 9, InstrumentCount: 1234, Timestamp: 1700000000000000002},
		port: wire.PortRefdata,
		fields: func(x wire.Message) map[string]any {
			m := x.(wire.ManifestSummary)
			return map[string]any{
				"channel_id": m.ChannelID, "valid": m.Valid, "manifest_seq": m.ManifestSeq,
				"instrument_count": m.InstrumentCount, "timestamp_ns": m.Timestamp,
			}
		},
	},
	"snapshot-end-v3.bin": {
		msg:  wire.SnapshotEnd{InstrumentID: 1, AnchorSeq: 918273645, SnapshotID: 77},
		port: wire.PortSnapshot,
		fields: func(x wire.Message) map[string]any {
			m := x.(wire.SnapshotEnd)
			return map[string]any{"instrument_id": m.InstrumentID, "anchor_seq": m.AnchorSeq, "snapshot_id": m.SnapshotID}
		},
	},
}

// same compares a decoded value with a manifest JSON value (float64 or string).
func same(got, want any) bool {
	switch w := want.(type) {
	case string:
		return got == w
	case float64:
		switch g := got.(type) {
		case uint8:
			return float64(g) == w
		case int8:
			return float64(g) == w
		case uint16:
			return float64(g) == w
		case uint32:
			return float64(g) == w
		case int64:
			return float64(g) == w
		case uint64:
			return float64(g) == w
		}
	}
	return false
}

func TestGoldenVectors(t *testing.T) {
	man, read := readGolden(t)
	seen := 0
	for _, v := range man.Vectors {
		c, ok := goldenCases[v.File]
		if !ok {
			continue
		}
		seen++
		t.Run(v.File, func(t *testing.T) {
			raw := read(v.File)
			if len(raw) != v.Size || int(raw[1]) != v.Size || wire.MessageLen(raw[0]) != v.Size {
				t.Fatalf("size: file %d, declared %d, layout %d, manifest %d", len(raw), raw[1], wire.MessageLen(raw[0]), v.Size)
			}
			if v.SchemaVersion != int(wire.SchemaVersion) {
				t.Fatalf("schema %d", v.SchemaVersion)
			}
			if wire.MessageFlags(raw) != v.FlagsOnWire {
				t.Fatalf("flags 0x%x, manifest 0x%x", wire.MessageFlags(raw), v.FlagsOnWire)
			}

			got, err := wire.Decode(raw)
			if err != nil {
				t.Fatal(err)
			}
			if got != c.msg {
				t.Fatalf("decode:\n got %+v\nwant %+v", got, c.msg)
			}
			decoded := c.fields(got)
			if len(decoded) != len(v.Fields) {
				t.Errorf("field count %d, manifest %d", len(decoded), len(v.Fields))
			}
			for name, want := range v.Fields {
				if g, ok := decoded[name]; !ok || !same(g, want) {
					t.Errorf("%s = %v, manifest %v", name, g, want)
				}
			}

			// The test encoder reproduces the vector, so frames built with it are right.
			f := wiretest.NewFrameWriter(0, c.port).Frame(c.msg)
			if enc := f[wire.FrameHeaderLen:]; !bytes.Equal(enc, raw) {
				t.Fatalf("encode:\n got %x\nwant %x", enc, raw)
			}
		})
	}
	if seen != len(goldenCases) {
		t.Fatalf("manifest carries %d of %d expected vectors", seen, len(goldenCases))
	}
}
