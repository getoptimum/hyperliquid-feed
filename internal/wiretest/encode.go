// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, encoders kept for tests only, reworded.

package wiretest

import (
	"slices"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

// grow extends b by n zeroed bytes and returns the extended slice and the new region, header written.
func grow(b []byte, typ uint8, n int) (out, m []byte) {
	l := len(b)
	out = slices.Grow(b, n)[:l+n]
	m = out[l:]
	clear(m)
	m[0] = typ
	m[1] = byte(n)
	return out, m
}

// Append appends m, header included, with Flags 0. It panics on a type it cannot encode.
func Append(b []byte, m wire.Message) []byte { //nolint:funlen // one case per message type
	switch m := m.(type) {
	case wire.Heartbeat:
		b, p := grow(b, wire.TypeHeartbeat, wire.LenHeartbeat)
		p[4] = m.ChannelID
		le.PutUint64(p[8:], m.Timestamp)
		return b
	case wire.InstrumentDefinition:
		b, p := grow(b, wire.TypeInstrumentDefinition, wire.LenInstrumentDefinition)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		copy(p[10:74], m.Symbol[:])
		copy(p[74:82], m.Leg1[:])
		copy(p[82:90], m.Leg2[:])
		p[90] = m.AssetClass
		p[91] = byte(m.PriceExponent)
		p[92] = byte(m.QtyExponent)
		p[93] = m.MarketModel
		le.PutUint64(p[94:], uint64(m.TickSize))
		le.PutUint64(p[102:], m.LotSize)
		le.PutUint64(p[110:], m.ContractValue)
		le.PutUint64(p[118:], m.Expiry)
		p[126] = m.SettleType
		p[127] = m.PriceBound
		le.PutUint16(p[128:], m.ManifestSeq)
		return b
	case wire.Quote:
		b, p := grow(b, wire.TypeQuote, wire.LenQuote)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		p[10] = m.UpdateFlags
		le.PutUint64(p[12:], m.SourceTimestamp)
		le.PutUint64(p[20:], uint64(m.BidPrice))
		le.PutUint64(p[28:], m.BidQuantity)
		le.PutUint64(p[36:], uint64(m.AskPrice))
		le.PutUint64(p[44:], m.AskQuantity)
		le.PutUint16(p[52:], m.BidSourceCount)
		le.PutUint16(p[54:], m.AskSourceCount)
		le.PutUint32(p[56:], m.VenueUpdateID)
		return b
	case wire.Trade:
		b, p := grow(b, wire.TypeTrade, wire.LenTrade)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		p[10] = m.AggressorSide
		p[11] = m.TradeFlags
		le.PutUint64(p[12:], m.SourceTimestamp)
		le.PutUint64(p[20:], uint64(m.TradePrice))
		le.PutUint64(p[28:], m.TradeQuantity)
		le.PutUint64(p[36:], m.TradeID)
		le.PutUint64(p[44:], m.CumulativeVolume)
		return b
	case wire.EndOfSession:
		b, p := grow(b, wire.TypeEndOfSession, wire.LenEndOfSession)
		le.PutUint64(p[4:], m.Timestamp)
		return b
	case wire.ManifestSummary:
		b, p := grow(b, wire.TypeManifestSummary, wire.LenManifestSummary)
		p[4] = m.ChannelID
		p[5] = m.Valid
		le.PutUint16(p[8:], m.ManifestSeq)
		le.PutUint32(p[12:], m.InstrumentCount)
		le.PutUint64(p[16:], m.Timestamp)
		return b
	case wire.Liquidation:
		b, p := grow(b, wire.TypeLiquidation, wire.LenLiquidation)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		p[10] = m.LiquidationFlags
		p[11] = m.Method
		le.PutUint64(p[12:], m.TradeID)
		le.PutUint64(p[20:], uint64(m.MarkPrice))
		copy(p[28:48], m.LiquidatedUser[:])
		return b
	case wire.OrderAdd:
		b, p := grow(b, wire.TypeOrderAdd, wire.LenOrderAdd)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		p[10] = m.Side
		p[11] = m.OrderFlags
		le.PutUint32(p[12:], m.PerInstrumentSeq)
		le.PutUint64(p[16:], m.OrderID)
		le.PutUint64(p[24:], m.EnterTimestamp)
		le.PutUint64(p[32:], uint64(m.Price))
		le.PutUint64(p[40:], m.Quantity)
		return b
	case wire.OrderCancel:
		b, p := grow(b, wire.TypeOrderCancel, wire.LenOrderCancel)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		p[10] = m.Reason
		le.PutUint32(p[12:], m.PerInstrumentSeq)
		le.PutUint64(p[16:], m.OrderID)
		le.PutUint64(p[24:], m.Timestamp)
		return b
	case wire.OrderExecute:
		b, p := grow(b, wire.TypeOrderExecute, wire.LenOrderExecute)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint16(p[8:], m.SourceID)
		p[10] = m.AggressorSide
		p[11] = m.ExecFlags
		le.PutUint32(p[12:], m.PerInstrumentSeq)
		le.PutUint64(p[16:], m.OrderID)
		le.PutUint64(p[24:], m.TradeID)
		le.PutUint64(p[32:], m.Timestamp)
		le.PutUint64(p[40:], uint64(m.ExecPrice))
		le.PutUint64(p[48:], m.ExecQuantity)
		return b
	case wire.BatchBoundary:
		b, p := grow(b, wire.TypeBatchBoundary, wire.LenBatchBoundary)
		le.PutUint32(p[4:], m.BatchID)
		le.PutUint64(p[8:], m.BatchTime)
		return b
	case wire.InstrumentReset:
		b, p := grow(b, wire.TypeInstrumentReset, wire.LenInstrumentReset)
		le.PutUint32(p[4:], m.InstrumentID)
		p[8] = m.Reason
		le.PutUint64(p[12:], m.NewAnchorSeq)
		le.PutUint64(p[20:], m.Timestamp)
		return b
	case wire.SnapshotBegin:
		b, p := grow(b, wire.TypeSnapshotBegin, wire.LenSnapshotBegin)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint64(p[8:], m.AnchorSeq)
		le.PutUint32(p[16:], m.TotalOrders)
		le.PutUint32(p[20:], m.SnapshotID)
		le.PutUint32(p[24:], m.LastInstrumentSeq)
		le.PutUint64(p[28:], m.Timestamp)
		return b
	case wire.SnapshotOrder:
		b, p := grow(b, wire.TypeSnapshotOrder, wire.LenSnapshotOrder)
		le.PutUint32(p[4:], m.SnapshotID)
		le.PutUint64(p[8:], m.OrderID)
		p[16] = m.Side
		p[17] = m.OrderFlags
		le.PutUint64(p[20:], m.EnterTimestamp)
		le.PutUint64(p[28:], uint64(m.Price))
		le.PutUint64(p[36:], m.Quantity)
		return b
	case wire.SnapshotEnd:
		b, p := grow(b, wire.TypeSnapshotEnd, wire.LenSnapshotEnd)
		le.PutUint32(p[4:], m.InstrumentID)
		le.PutUint64(p[8:], m.AnchorSeq)
		le.PutUint32(p[16:], m.SnapshotID)
		return b
	}
	panic("wiretest: cannot encode this message type")
}
