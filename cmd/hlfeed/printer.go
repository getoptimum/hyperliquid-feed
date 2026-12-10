package main

import (
	"cmp"
	"encoding/json"
	"io"
	"log/slog"
	"slices"

	"github.com/getoptimum/hyperliquid-feed/book"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

type instKey struct {
	ch uint8
	id uint32
}

// printer turns frames into JSON lines. Messages for an instrument whose definition has not arrived
// yet (definitions repeat every 30 s) are skipped, since their symbol and decimals are unknown.
type printer struct {
	o         *options
	enc       *json.Encoder
	log       *slog.Logger
	defs      map[instKey]wire.InstrumentDefinition
	books     *book.Books
	cm        *channelMode
	changed   map[instKey]bool
	unnamed   map[instKey]bool // ready before its definition arrived, so "ready" is still owed
	malformed int
	waiting   bool // logged that messages are skipped until definitions arrive
}

func newPrinter(o *options, w io.Writer, log *slog.Logger) *printer {
	p := &printer{o: o, enc: json.NewEncoder(w), log: log, defs: map[instKey]wire.InstrumentDefinition{}}
	switch o.mode {
	case "book":
		p.books = book.New(bookListener{p})
		p.changed, p.unnamed = map[instKey]bool{}, map[instKey]bool{}
	case "channels":
		p.cm = newChannelMode(p)
		p.books = book.New(p.cm)
	}
	return p
}

// frame prints one frame of a feed whose frames open with magic.
func (p *printer) frame(magic uint16, port wire.Port, frame []byte) {
	if p.cm != nil && magic == wire.MagicTOB {
		if port == wire.PortMktdata || port == wire.PortRefdata {
			p.cm.tob(frame)
		}
		return
	}
	if p.books != nil {
		if p.books.Frame(port, frame) != nil {
			p.malformed++
		}
		return
	}
	if port == wire.PortSnapshot {
		return // snapshots are for book mode
	}
	h, body, err := wire.ParseFrameAs(magic, frame)
	if err != nil {
		p.malformed++
		return
	}
	for len(body) > 0 {
		typ, msg, rest, err := wire.NextMessage(body)
		if err != nil {
			p.malformed++
			return
		}
		body = rest
		if typ != 0 {
			p.event(h.ChannelID, typ, msg)
		}
	}
}

// def returns the definition of an instrument that passes the -symbols filter.
func (p *printer) def(ch uint8, id uint32) (wire.InstrumentDefinition, string, bool) {
	d, ok := p.defs[instKey{ch, id}]
	if !ok {
		if !p.waiting {
			p.waiting = true
			p.log.Info("skipping messages until instrument definitions arrive (up to 30 s)")
		}
		return d, "", false
	}
	sym := wire.Text(d.Symbol[:])
	return d, sym, p.o.symbols == nil || p.o.symbols[sym]
}

func (p *printer) emit(v any) { _ = p.enc.Encode(v) }

func side(s uint8) string {
	switch s {
	case wire.SideBid:
		return "bid"
	case wire.SideAsk:
		return "ask"
	}
	return "unknown"
}

func aggressor(s uint8) string {
	switch s {
	case wire.AggressorBuy:
		return "buy"
	case wire.AggressorSell:
		return "sell"
	}
	return "unknown"
}

type head struct {
	Type         string `json:"type"`
	Channel      uint8  `json:"channel"`
	Symbol       string `json:"symbol"`
	InstrumentID uint32 `json:"instrument_id"`
}

func sameDef(a, b wire.InstrumentDefinition) bool {
	a.ManifestSeq = b.ManifestSeq
	return a == b
}

// definition prints an InstrumentDefinition the first time it arrives or when it changes.
func (p *printer) definition(ch uint8, msg []byte) {
	m, err := wire.DecodeInstrumentDefinition(msg)
	if err != nil {
		p.malformed++
		return
	}
	k := instKey{ch, m.InstrumentID}
	// Manifest Seq changes whenever any instrument does, and is not printed.
	if old, ok := p.defs[k]; ok && sameDef(old, m) {
		p.defs[k] = m
		return
	}
	p.defs[k] = m
	if _, sym, ok := p.def(ch, m.InstrumentID); ok {
		p.emit(struct {
			head
			Leg1          string `json:"leg1"`
			Leg2          string `json:"leg2"`
			PriceExponent int8   `json:"price_exponent"`
			QtyExponent   int8   `json:"qty_exponent"`
			TickSize      string `json:"tick_size"`
			LotSize       string `json:"lot_size"`
		}{
			head{"instrument", ch, sym, m.InstrumentID},
			wire.Text(m.Leg1[:]), wire.Text(m.Leg2[:]),
			m.PriceExponent, m.QtyExponent, wire.Scale(m.TickSize, m.PriceExponent), wire.Scale(m.LotSize, m.QtyExponent),
		})
	}
}

func (p *printer) event(ch, typ uint8, msg []byte) {
	switch typ {
	case wire.TypeInstrumentDefinition:
		p.definition(ch, msg)
	case wire.TypeOrderAdd:
		m, err := wire.DecodeOrderAdd(msg)
		if err != nil {
			p.malformed++
			return
		}
		if d, sym, ok := p.def(ch, m.InstrumentID); ok {
			p.emit(struct {
				head
				Seq     uint32 `json:"seq"`
				OrderID uint64 `json:"order_id"`
				Side    string `json:"side"`
				Price   string `json:"price"`
				Qty     string `json:"qty"`
				Flags   uint8  `json:"flags"`
				Ts      uint64 `json:"ts"`
			}{
				head{"add", ch, sym, m.InstrumentID},
				m.PerInstrumentSeq, m.OrderID, side(m.Side),
				wire.Scale(m.Price, d.PriceExponent), wire.Scale(m.Quantity, d.QtyExponent), m.OrderFlags, m.EnterTimestamp,
			})
		}
	case wire.TypeOrderCancel:
		m, err := wire.DecodeOrderCancel(msg)
		if err != nil {
			p.malformed++
			return
		}
		if _, sym, ok := p.def(ch, m.InstrumentID); ok {
			p.emit(struct {
				head
				Seq     uint32 `json:"seq"`
				OrderID uint64 `json:"order_id"`
				Reason  uint8  `json:"reason"`
				Ts      uint64 `json:"ts"`
			}{head{"cancel", ch, sym, m.InstrumentID}, m.PerInstrumentSeq, m.OrderID, m.Reason, m.Timestamp})
		}
	case wire.TypeOrderExecute:
		m, err := wire.DecodeOrderExecute(msg)
		if err != nil {
			p.malformed++
			return
		}
		if d, sym, ok := p.def(ch, m.InstrumentID); ok {
			p.emit(struct {
				head
				Seq       uint32 `json:"seq"`
				OrderID   uint64 `json:"order_id"`
				TradeID   uint64 `json:"trade_id"`
				Price     string `json:"price"`
				Qty       string `json:"qty"`
				Aggressor string `json:"aggressor"`
				FullFill  bool   `json:"full_fill"`
				Ts        uint64 `json:"ts"`
			}{
				head{"execute", ch, sym, m.InstrumentID},
				m.PerInstrumentSeq, m.OrderID, m.TradeID,
				wire.Scale(m.ExecPrice, d.PriceExponent), wire.Scale(m.ExecQuantity, d.QtyExponent),
				aggressor(m.AggressorSide), m.ExecFlags&wire.ExecFlagFullFill != 0, m.Timestamp,
			})
		}
	case wire.TypeTrade:
		m, err := wire.DecodeTrade(msg)
		if err != nil {
			p.malformed++
			return
		}
		if d, sym, ok := p.def(ch, m.InstrumentID); ok {
			p.emit(struct {
				head
				TradeID   uint64 `json:"trade_id"`
				Price     string `json:"price"`
				Qty       string `json:"qty"`
				Aggressor string `json:"aggressor"`
				Ts        uint64 `json:"ts"`
			}{
				head{"trade", ch, sym, m.InstrumentID},
				m.TradeID, wire.Scale(m.TradePrice, d.PriceExponent),
				wire.Scale(m.TradeQuantity, d.QtyExponent), aggressor(m.AggressorSide), m.SourceTimestamp,
			})
		}
	case wire.TypeQuote:
		m, err := wire.DecodeQuote(msg)
		if err != nil {
			p.malformed++
			return
		}
		if d, sym, ok := p.def(ch, m.InstrumentID); ok {
			type quoteSide struct {
				Price  string `json:"price"`
				Qty    string `json:"qty"`
				Orders uint16 `json:"orders"`
			}
			var bid, ask *quoteSide
			if m.UpdateFlags&wire.QuoteBidGone == 0 {
				bid = &quoteSide{wire.Scale(m.BidPrice, d.PriceExponent), wire.Scale(m.BidQuantity, d.QtyExponent), m.BidSourceCount}
			}
			if m.UpdateFlags&wire.QuoteAskGone == 0 {
				ask = &quoteSide{wire.Scale(m.AskPrice, d.PriceExponent), wire.Scale(m.AskQuantity, d.QtyExponent), m.AskSourceCount}
			}
			p.emit(struct {
				head
				Bid *quoteSide `json:"bid"`
				Ask *quoteSide `json:"ask"`
				Ts  uint64     `json:"ts"`
			}{head{"quote", ch, sym, m.InstrumentID}, bid, ask, m.SourceTimestamp})
		}
	case wire.TypeInstrumentReset:
		m, err := wire.DecodeInstrumentReset(msg)
		if err != nil {
			p.malformed++
			return
		}
		if _, sym, ok := p.def(ch, m.InstrumentID); ok {
			p.emit(struct {
				head
				Reason uint8  `json:"reason"`
				Ts     uint64 `json:"ts"`
			}{head{"reset", ch, sym, m.InstrumentID}, m.Reason, m.Timestamp})
		}
	case wire.TypeBatchBoundary:
		m, err := wire.DecodeBatchBoundary(msg)
		if err != nil {
			p.malformed++
			return
		}
		p.emit(block{"block", ch, m.BatchID, m.BatchTime})
	}
}

type block struct {
	Type    string `json:"type"`
	Channel uint8  `json:"channel"`
	Block   uint32 `json:"block"`
	Ts      uint64 `json:"ts"`
}

type level struct {
	Price  string `json:"price"`
	Qty    string `json:"qty"`
	Orders int    `json:"orders"`
}

// bookListener prints books at batch boundaries and recovery transitions as status lines.
type bookListener struct{ p *printer }

func (l bookListener) symbol(inst *book.Instrument) (string, bool) {
	if inst.Def == nil {
		return "", false
	}
	sym := wire.Text(inst.Def.Symbol[:])
	return sym, l.p.o.symbols == nil || l.p.o.symbols[sym]
}

func (l bookListener) status(ch uint8, inst *book.Instrument, s string) {
	if sym, ok := l.symbol(inst); ok {
		l.p.emit(struct {
			head
			Status string `json:"status"`
		}{head{"status", ch, sym, inst.ID}, s})
	}
}

func (l bookListener) Definition(ch uint8, inst *book.Instrument) {
	if k := (instKey{ch, inst.ID}); l.p.unnamed[k] {
		delete(l.p.unnamed, k)
		l.status(ch, inst, "ready")
	}
}

func (l bookListener) Rebaseline(ch uint8, inst *book.Instrument) {
	k := instKey{ch, inst.ID}
	if inst.Def == nil {
		l.p.unnamed[k] = true
	}
	l.status(ch, inst, "ready")
	l.p.changed[k] = true
}

func (l bookListener) Clear(ch uint8, inst *book.Instrument) {
	delete(l.p.unnamed, instKey{ch, inst.ID})
	l.status(ch, inst, "resync")
}

func (l bookListener) Change(ch uint8, inst *book.Instrument, _ book.Change) {
	l.p.changed[instKey{ch, inst.ID}] = true
}

func (l bookListener) Reset(ch uint8) {
	l.p.emit(struct {
		Type    string `json:"type"`
		Channel uint8  `json:"channel"`
		Status  string `json:"status"`
	}{"status", ch, "channel_reset"})
}

func (bookListener) Trade(uint8, wire.Trade) {}
func (bookListener) FrameEnd(uint8)          {}

func (l bookListener) Boundary(ch uint8, b wire.BatchBoundary) {
	var keys []instKey
	for k := range l.p.changed {
		if k.ch == ch {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, func(a, b instKey) int { return cmp.Compare(a.id, b.id) })
	for _, k := range keys {
		inst := l.p.books.Instrument(ch, k.id)
		if inst == nil || inst.Status != book.Ready {
			delete(l.p.changed, k)
			continue
		}
		sym, ok := l.symbol(inst)
		if inst.Def == nil {
			continue // printed once its definition arrives
		}
		delete(l.p.changed, k)
		if !ok {
			continue
		}
		bids, asks := inst.Levels(l.p.o.depth)
		l.p.emit(struct {
			head
			Block uint32  `json:"block"`
			Ts    uint64  `json:"ts"`
			Bids  []level `json:"bids"`
			Asks  []level `json:"asks"`
		}{head{"book", ch, sym, inst.ID}, b.BatchID, b.BatchTime, levels(bids, inst.Def), levels(asks, inst.Def)})
	}
}

func levels(ls []book.Level, d *wire.InstrumentDefinition) []level {
	out := make([]level, len(ls))
	for i, l := range ls {
		out[i] = level{wire.Scale(l.Price, d.PriceExponent), wire.Scale(l.Qty, d.QtyExponent), l.Orders}
	}
	return out
}
