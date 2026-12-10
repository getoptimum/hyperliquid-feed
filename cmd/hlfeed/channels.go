package main

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/getoptimum/hyperliquid-feed/book"
	"github.com/getoptimum/hyperliquid-feed/client"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

// channelMode prints the feeds as typed channel messages (docs/channels.md): MBO feeds as
// l4BookSnapshot, l4BookUpdates and trades, optionally l2Book and bbo from the rebuilt books; TOB feeds as
// bbo and trades. Fields the feeds do not carry (user, users, hash) are null.
type channelMode struct {
	p      *printer
	seq    map[string]uint64           // per message type, like a per-subscription seq
	known  map[instKey]map[uint64]bool // resting order ids, to tell a new order from an update
	diffs  map[uint8][]queued          // the block's diffs per channel, sent at its BatchBoundary
	trades map[uint8][]cmTrade         // an MBO block's trades, sent at its BatchBoundary
	owed   map[instKey]bool            // ready before its definition: the snapshot goes out with the definition
	// mbo and tob are the channels with an MBO or a TOB feed. Where a channel has both, trades come from MBO and
	// bbo from TOB only, so neither prints twice.
	mboCh, tobCh map[uint8]bool
	height       map[uint8]uint32 // last block per channel
	l2           map[instKey]bool // instruments changed in the block, for l2Book and bbo
	// since is when hlfeed started (unix ns) with -replay: replayed trades from before it are not new, and the
	// trades channel sends only new ones.
	since uint64
}

// queued is a diff waiting for its block's BatchBoundary.
type queued struct {
	id uint32
	d  any
}

func newChannelMode(p *printer) *channelMode {
	h := &channelMode{
		p: p, seq: map[string]uint64{}, known: map[instKey]map[uint64]bool{}, diffs: map[uint8][]queued{},
		trades: map[uint8][]cmTrade{}, height: map[uint8]uint32{}, l2: map[instKey]bool{}, owed: map[instKey]bool{},
		mboCh: map[uint8]bool{}, tobCh: map[uint8]bool{},
	}
	if p.o.replay {
		h.since = uint64(time.Now().UnixNano())
	}
	for _, f := range p.o.feeds {
		if client.IsTOB(f) {
			h.tobCh[client.Channel(f)] = true
		} else {
			h.mboCh[client.Channel(f)] = true
		}
	}
	return h
}

// dropQueued forgets the instrument's diffs not yet sent: a snapshot or recovery supersedes them.
func (h *channelMode) dropQueued(ch uint8, id uint32) {
	h.diffs[ch] = slices.DeleteFunc(h.diffs[ch], func(q queued) bool { return q.id == id })
}

// mboBBO reports whether an MBO channel prints bbo from its books: only when asked for by name and no TOB feed
// of the channel already sends it.
func (h *channelMode) mboBBO(ch uint8) bool {
	return h.p.o.chans["bbo"] && h.p.o.chansNamed && !h.tobCh[ch]
}

// Diffs in their documented field order; user is always null, the feeds carry no users.
type (
	cmNew struct {
		Type string  `json:"type"`
		Coin string  `json:"coin"`
		OID  uint64  `json:"oid"`
		User *string `json:"user"`
		Side string  `json:"side"`
		Px   string  `json:"px"`
		Sz   string  `json:"sz"`
	}
	cmUpdate struct {
		Type string `json:"type"`
		Coin string `json:"coin"`
		OID  uint64 `json:"oid"`
		Sz   string `json:"sz"`
	}
	cmRemove struct {
		Type string `json:"type"`
		Coin string `json:"coin"`
		OID  uint64 `json:"oid"`
	}
)

type cmTrade struct {
	Coin  string    `json:"coin"`
	Side  string    `json:"side"`
	Px    string    `json:"px"`
	Sz    string    `json:"sz"`
	Hash  *string   `json:"hash"`
	Time  uint64    `json:"time"`
	TID   uint64    `json:"tid"`
	Users *[]string `json:"users"`
}

type cmLevel struct {
	Px string `json:"px"`
	Sz string `json:"sz"`
	N  int    `json:"n"`
}

type cmEnvelope struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
	Seq     uint64 `json:"seq"`
	Cursor  string `json:"cursor"`
	Data    any    `json:"data,omitempty"`
	Trades  any    `json:"trades,omitempty"`
}

// send writes one message of type typ, its payload under "data" or, for trades, "trades".
func (h *channelMode) send(typ string, payload any) {
	h.seq[typ]++
	m := cmEnvelope{Type: typ, Channel: typ, Seq: h.seq[typ], Cursor: "0"}
	if typ == "trades" {
		m.Trades = payload
	} else {
		m.Data = payload
	}
	h.p.emit(m)
}

// hlNum renders an exact decimal as Hyperliquid does: no trailing zeros, but at least one decimal.
func hlNum[T int64 | uint64](v T, exp int8) string {
	s := wire.Scale(v, exp)
	if !strings.Contains(s, ".") {
		return s + ".0"
	}
	s = strings.TrimRight(s, "0")
	if strings.HasSuffix(s, ".") {
		s += "0"
	}
	return s
}

func hlSide(s uint8) string {
	if s == wire.SideAsk {
		return "A"
	}
	return "B"
}

func ms(ns uint64) uint64 { return ns / 1e6 }

func (h *channelMode) coin(inst *book.Instrument) (string, bool) {
	if inst.Def == nil {
		return "", false
	}
	sym := wire.Text(inst.Def.Symbol[:])
	return sym, h.p.o.symbols == nil || h.p.o.symbols[sym]
}

// Definition is a no-op: instruments have no message of their own here.
func (h *channelMode) Definition(ch uint8, inst *book.Instrument) {
	k := instKey{ch, inst.ID}
	if h.owed[k] && inst.Status == book.Ready {
		delete(h.owed, k)
		h.Rebaseline(ch, inst)
	}
}

// Rebaseline sends the instrument's whole book as an l4BookSnapshot, each order [user, px, sz, oid], bids
// best first.
func (h *channelMode) Rebaseline(ch uint8, inst *book.Instrument) {
	k := instKey{ch, inst.ID}
	ids := map[uint64]bool{}
	for id := range inst.Orders {
		ids[id] = true
	}
	h.known[k] = ids
	h.dropQueued(ch, inst.ID)
	if inst.Def == nil {
		h.owed[k] = true
		return
	}
	coin, ok := h.coin(inst)
	if !ok {
		return
	}
	h.l2[k] = true // the whole book is new to l2Book and bbo too
	var bids, asks []book.Order
	for _, o := range inst.Orders {
		if o.Side == wire.SideAsk {
			asks = append(asks, o)
		} else {
			bids = append(bids, o)
		}
	}
	slices.SortFunc(bids, func(a, b book.Order) int {
		return cmp.Or(cmp.Compare(b.Price, a.Price), cmp.Compare(a.EnterTs, b.EnterTs))
	})
	slices.SortFunc(asks, func(a, b book.Order) int {
		return cmp.Or(cmp.Compare(a.Price, b.Price), cmp.Compare(a.EnterTs, b.EnterTs))
	})
	rows := func(os []book.Order) [][]any {
		out := make([][]any, len(os))
		for i, o := range os {
			out[i] = []any{nil, hlNum(o.Price, inst.Def.PriceExponent), hlNum(o.Qty, inst.Def.QtyExponent), o.ID}
		}
		return out
	}
	if !h.p.o.chans["l4BookUpdates"] {
		return
	}
	h.send("l4BookSnapshot", map[string]any{
		"scope": "coins", "height": h.height[ch], "timestamp": ms(inst.LastTs), "coins": []string{coin},
		"chunk": 0, "totalChunks": 1, "isFinal": true,
		"markets": []map[string]any{{"coin": coin, "bids": rows(bids), "asks": rows(asks)}},
	})
}

// Clear says the instrument's book is not trustworthy until its next l4BookSnapshot.
func (h *channelMode) Clear(ch uint8, inst *book.Instrument) {
	delete(h.known, instKey{ch, inst.ID})
	delete(h.owed, instKey{ch, inst.ID})
	h.dropQueued(ch, inst.ID)
	if coin, ok := h.coin(inst); ok && h.p.o.chans["l4BookUpdates"] {
		h.send("l4BookRecoveryUnavailable", map[string]any{"scope": "coins", "coins": []string{coin}, "reason": "resync"})
	}
}

func (h *channelMode) Change(ch uint8, inst *book.Instrument, c book.Change) {
	k := instKey{ch, inst.ID}
	h.l2[k] = true
	ids := h.known[k]
	if ids == nil {
		ids = map[uint64]bool{}
		h.known[k] = ids
	}
	coin, ok := h.coin(inst)
	o := c.Order
	switch {
	case c.Deleted:
		delete(ids, o.ID)
		if ok {
			h.diffs[ch] = append(h.diffs[ch], queued{inst.ID, cmRemove{"remove", coin, o.ID}})
		}
	case ids[o.ID]:
		if ok {
			h.diffs[ch] = append(h.diffs[ch], queued{inst.ID, cmUpdate{"update", coin, o.ID, hlNum(o.Qty, inst.Def.QtyExponent)}})
		}
	default:
		ids[o.ID] = true
		if ok {
			h.diffs[ch] = append(h.diffs[ch], queued{inst.ID, cmNew{
				Type: "new", Coin: coin, OID: o.ID, Side: hlSide(o.Side),
				Px: hlNum(o.Price, inst.Def.PriceExponent), Sz: hlNum(o.Qty, inst.Def.QtyExponent),
			}})
		}
	}
}

// Reset is reported per instrument by the Clears that follow it.
func (*channelMode) Reset(uint8) {}

func (h *channelMode) Trade(ch uint8, t wire.Trade) {
	inst := h.p.books.Instrument(ch, t.InstrumentID)
	if inst == nil {
		return
	}
	if t, ok := hlTrade(h.p, inst.Def, t); ok {
		h.trades[ch] = append(h.trades[ch], t)
	}
}

func hlTrade(p *printer, d *wire.InstrumentDefinition, t wire.Trade) (cmTrade, bool) {
	if d == nil || t.SourceTimestamp < p.cm.since {
		return cmTrade{}, false
	}
	coin := wire.Text(d.Symbol[:])
	if p.o.symbols != nil && !p.o.symbols[coin] {
		return cmTrade{}, false
	}
	side := "B"
	if t.AggressorSide == wire.AggressorSell {
		side = "A"
	}
	return cmTrade{
		Coin: coin, Side: side, Px: hlNum(t.TradePrice, d.PriceExponent), Sz: hlNum(t.TradeQuantity, d.QtyExponent),
		Time: ms(t.SourceTimestamp), TID: t.TradeID,
	}, true
}

func (*channelMode) FrameEnd(uint8) {}

// Boundary sends the block's l4BookUpdates and trades of the channel, then the requested l2Book and bbo of
// the instruments it changed.
func (h *channelMode) Boundary(ch uint8, b wire.BatchBoundary) {
	h.height[ch] = b.BatchID
	if q := h.diffs[ch]; len(q) > 0 && h.p.o.chans["l4BookUpdates"] {
		diffs := make([]any, len(q))
		for i := range q {
			diffs[i] = q[i].d
		}
		h.send("l4BookUpdates", map[string]any{"height": b.BatchID, "timestamp": ms(b.BatchTime), "diffs": diffs})
	}
	h.diffs[ch] = h.diffs[ch][:0]
	h.sendTrades(h.trades[ch])
	h.trades[ch] = h.trades[ch][:0]
	if !h.p.o.chans["l2Book"] && !h.mboBBO(ch) {
		maps.DeleteFunc(h.l2, func(k instKey, _ bool) bool { return k.ch == ch }) // other channels' blocks are still open
		return
	}
	var keys []instKey
	for k := range h.l2 {
		if k.ch == ch {
			keys = append(keys, k)
			delete(h.l2, k)
		}
	}
	slices.SortFunc(keys, func(a, b instKey) int { return cmp.Compare(a.id, b.id) })
	for _, k := range keys {
		inst := h.p.books.Instrument(ch, k.id)
		if inst == nil || inst.Status != book.Ready {
			continue
		}
		coin, ok := h.coin(inst)
		if !ok {
			continue
		}
		bids, asks := inst.Levels(h.p.o.depth)
		lv := func(ls []book.Level) []cmLevel {
			out := make([]cmLevel, len(ls))
			for i, l := range ls {
				out[i] = cmLevel{hlNum(l.Price, inst.Def.PriceExponent), hlNum(l.Qty, inst.Def.QtyExponent), l.Orders}
			}
			return out
		}
		if h.p.o.chans["l2Book"] {
			h.send("l2Book", map[string]any{"coin": coin, "time": ms(b.BatchTime), "levels": [2][]cmLevel{lv(bids), lv(asks)}})
		}
		if h.mboBBO(ch) {
			h.bbo(coin, ms(b.BatchTime), first(lv(bids)), first(lv(asks)))
		}
	}
}

func first(ls []cmLevel) *cmLevel {
	if len(ls) == 0 {
		return nil
	}
	return &ls[0]
}

func (h *channelMode) bbo(coin string, at uint64, bid, ask *cmLevel) {
	if h.p.o.chans["bbo"] {
		h.send("bbo", map[string]any{"coin": coin, "time": at, "bbo": [2]*cmLevel{bid, ask}})
	}
}

func (h *channelMode) sendTrades(ts []cmTrade) {
	if len(ts) > 0 && h.p.o.chans["trades"] {
		h.send("trades", ts)
	}
}

// tob handles a top-of-book frame: each Quote is a bbo, the frame's Trades one trades message.
func (h *channelMode) tob(frame []byte) {
	hdr, body, err := wire.ParseFrameAs(wire.MagicTOB, frame)
	if err != nil {
		h.p.malformed++
		return
	}
	ch := hdr.ChannelID
	var trades []cmTrade
	for len(body) > 0 {
		typ, msg, rest, err := wire.NextMessage(body)
		if err != nil {
			h.p.malformed++
			return
		}
		body = rest
		switch typ {
		case wire.TypeInstrumentDefinition:
			if m, err := wire.DecodeInstrumentDefinition(msg); err == nil {
				h.p.defs[instKey{ch, m.InstrumentID}] = m
			}
		case wire.TypeTrade:
			if h.mboCh[ch] {
				continue // the channel's MBO feed prints its trades
			}
			if m, err := wire.DecodeTrade(msg); err == nil {
				if d, ok := h.p.defs[instKey{ch, m.InstrumentID}]; ok {
					if t, ok := hlTrade(h.p, &d, m); ok {
						trades = append(trades, t)
					}
				}
			}
		case wire.TypeQuote:
			m, err := wire.DecodeQuote(msg)
			if err != nil {
				h.p.malformed++
				continue
			}
			d, coin, ok := h.p.def(ch, m.InstrumentID)
			if !ok {
				continue
			}
			var bid, ask *cmLevel
			if m.UpdateFlags&wire.QuoteBidGone == 0 {
				bid = &cmLevel{hlNum(m.BidPrice, d.PriceExponent), hlNum(m.BidQuantity, d.QtyExponent), int(m.BidSourceCount)}
			}
			if m.UpdateFlags&wire.QuoteAskGone == 0 {
				ask = &cmLevel{hlNum(m.AskPrice, d.PriceExponent), hlNum(m.AskQuantity, d.QtyExponent), int(m.AskSourceCount)}
			}
			h.bbo(coin, ms(m.SourceTimestamp), bid, ask)
		}
	}
	h.sendTrades(trades)
}
