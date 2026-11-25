// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

// Package book rebuilds order-level books from MBO frames: snapshots anchor each instrument's book and
// the deltas after the anchor keep it current. Channels are independent; Manifest Seq changes do not
// retire instruments. docs/wire-format.md describes the rules.
package book

import (
	"errors"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

// Status is an instrument's recovery state.
type Status uint8

// Instrument states.
const (
	AwaitingSnapshot Status = iota
	BuildingSnapshot
	Ready
	Gap
)

// maxBuffered bounds the deltas held for one instrument while it waits for a snapshot: far more
// than one snapshot cycle of the busiest market, about 10 MB at most.
const maxBuffered = 1 << 16

// Order is one resting order.
type Order struct {
	ID      uint64
	Side    uint8
	Flags   uint8
	EnterTs uint64
	Price   int64
	Qty     uint64
}

// Change is one order's resulting state after a delta: present with its remaining quantity, or gone.
type Change struct {
	Deleted bool
	Order   Order
	Ts      uint64 // venue time of the delta
}

// Listener receives the book's transitions, on the goroutine that calls Frame or Apply.
type Listener interface {
	// Definition reports an InstrumentDefinition; inst.Def is set.
	Definition(ch uint8, inst *Instrument)
	// Rebaseline reports that inst became Ready: its whole book is inst.Orders.
	Rebaseline(ch uint8, inst *Instrument)
	// Clear reports that a Ready inst stopped being trustworthy (gap, reset, failed snapshot).
	Clear(ch uint8, inst *Instrument)
	// Change reports a delta applied to a Ready inst.
	Change(ch uint8, inst *Instrument, c Change)
	// Reset reports a Reset Count change, before the Clears of the channel's ready books.
	Reset(ch uint8)
	Trade(ch uint8, t wire.Trade)
	Boundary(ch uint8, b wire.BatchBoundary)
	// FrameEnd follows every mktdata frame that was processed.
	FrameEnd(ch uint8)
}

// Instrument is one instrument's book and recovery state.
type Instrument struct {
	ID     uint32
	Def    *wire.InstrumentDefinition
	Status Status
	Orders map[uint64]Order
	LastTs uint64 // venue time of the last applied delta or snapshot

	lastMkt   uint64
	anchor    uint64 // Anchor Seq of the snapshot the book was last built from
	lastInst  uint32
	minAnchor uint64 // after InstrumentReset, snapshots anchored below this are stale
	snap      *openSnap
	buf       []delta
}

type openSnap struct {
	id, total, got, lastInst uint32
	anchor                   uint64
	ts                       uint64
	orders                   map[uint64]Order
}

type delta struct {
	seq     uint64
	instSeq uint32
	typ     uint8
	add     wire.OrderAdd
	cancel  wire.OrderCancel
	exec    wire.OrderExecute
}

type channel struct {
	id       uint8
	reset    uint8
	lastSeq  [wire.NumPorts]uint64
	seqSeen  [wire.NumPorts]bool
	insts    map[uint32]*Instrument
	openInst *Instrument
	floor    uint64 // snapshots anchored below this may predate frames never received
	// sessionTs is the Send Timestamp of the first frame seen from the current Reset Count.
	sessionTs uint64
}

// Books holds every channel's instruments.
type Books struct {
	l        Listener
	channels map[uint8]*channel
}

// New returns empty Books reporting to l.
func New(l Listener) *Books { return &Books{l: l, channels: map[uint8]*channel{}} }

// Each calls fn for every instrument of every channel.
func (b *Books) Each(fn func(ch uint8, inst *Instrument)) {
	for id, c := range b.channels {
		for _, inst := range c.insts {
			fn(id, inst)
		}
	}
}

// Instrument returns one instrument, or nil.
func (b *Books) Instrument(ch uint8, id uint32) *Instrument {
	if c := b.channels[ch]; c != nil {
		return c.insts[id]
	}
	return nil
}

// ErrPort reports a port outside the channel's three.
var ErrPort = errors.New("book: invalid port")

// Frame applies one frame received on port. Malformed frames are returned as errors and ignored.
func (b *Books) Frame(port wire.Port, frame []byte) error {
	if !port.Valid() {
		return ErrPort
	}
	h, body, err := wire.ParseFrame(frame)
	if err != nil {
		return err
	}
	b.Apply(port, h, body)
	return nil
}

// Apply applies a frame whose header the caller has already parsed with [wire.ParseFrame]. It
// ignores an invalid port.
func (b *Books) Apply(port wire.Port, h wire.FrameHeader, body []byte) {
	if !port.Valid() {
		return
	}
	c := b.channels[h.ChannelID]
	switch {
	case c == nil:
		c = &channel{id: h.ChannelID, insts: map[uint32]*Instrument{}, sessionTs: h.SendTsNs}
		b.channels[h.ChannelID] = c
	case wire.Straggler(h, c.reset, c.sessionTs):
		return
	case h.ResetCount != c.reset:
		b.channelReset(c)
		c.sessionTs = h.SendTsNs
	}
	c.reset = h.ResetCount
	if port == wire.PortMktdata && !c.seqSeen[port] && h.Seq > 0 {
		// Snapshots taken before the first mktdata frame we see may predate frames we never got.
		c.floor = max(c.floor, h.Seq-1)
		for _, inst := range c.insts {
			switch {
			case inst.Status == Ready && inst.lastMkt+1 < h.Seq,
				inst.Status != Ready && inst.snap != nil && inst.snap.anchor+1 < h.Seq:
				b.restart(c, inst, h.Seq-1)
			case inst.Status != Ready:
				inst.minAnchor = max(inst.minAnchor, h.Seq-1)
			}
		}
	}
	if c.seqSeen[port] {
		if h.Seq <= c.lastSeq[port] {
			return // duplicate or late frame
		}
		if h.Seq != c.lastSeq[port]+1 {
			switch {
			case port == wire.PortSnapshot && c.openInst != nil:
				b.fail(c, c.openInst)
			case port == wire.PortMktdata:
				b.invalidate(c, h.Seq)
			}
		}
	}
	c.lastSeq[port], c.seqSeen[port] = h.Seq, true

	for len(body) > 0 {
		typ, msg, rest, err := wire.NextMessage(body)
		if err != nil {
			if port == wire.PortMktdata {
				b.invalidate(c, h.Seq+1) // this frame was only partly applied, so only a later anchor will do
			}
			break
		}
		body = rest
		b.message(c, port, h.Seq, typ, msg)
	}
	if port == wire.PortMktdata {
		b.l.FrameEnd(c.id)
	}
}

func (b *Books) message(c *channel, port wire.Port, seq uint64, typ uint8, msg []byte) {
	switch port {
	case wire.PortMktdata:
		b.mktdata(c, seq, typ, msg)
	case wire.PortRefdata:
		if typ == wire.TypeInstrumentDefinition {
			if d, err := wire.DecodeInstrumentDefinition(msg); err == nil {
				inst := c.inst(d.InstrumentID)
				inst.Def = &d
				b.l.Definition(c.id, inst)
			}
		}
	case wire.PortSnapshot:
		b.snapshot(c, typ, msg)
	}
}

func (b *Books) mktdata(c *channel, seq uint64, typ uint8, msg []byte) {
	d := delta{seq: seq, typ: typ}
	var (
		id  uint32
		err error
	)
	switch typ {
	case wire.TypeOrderAdd:
		d.add, err = wire.DecodeOrderAdd(msg)
		d.instSeq, id = d.add.PerInstrumentSeq, d.add.InstrumentID
	case wire.TypeOrderCancel:
		d.cancel, err = wire.DecodeOrderCancel(msg)
		d.instSeq, id = d.cancel.PerInstrumentSeq, d.cancel.InstrumentID
	case wire.TypeOrderExecute:
		d.exec, err = wire.DecodeOrderExecute(msg)
		d.instSeq, id = d.exec.PerInstrumentSeq, d.exec.InstrumentID
	case wire.TypeInstrumentReset:
		var m wire.InstrumentReset
		if m, err = wire.DecodeInstrumentReset(msg); err == nil {
			b.instrumentReset(c, m)
			return
		}
	case wire.TypeTrade:
		if m, err := wire.DecodeTrade(msg); err == nil {
			b.l.Trade(c.id, m)
		}
		return
	case wire.TypeBatchBoundary:
		if m, err := wire.DecodeBatchBoundary(msg); err == nil {
			b.l.Boundary(c.id, m)
		}
		return
	default:
		return
	}
	if err != nil {
		b.invalidate(c, seq+1) // a book-affecting message we cannot read is as lost as a frame
		return
	}
	inst := c.inst(id)
	if inst.Status != Ready {
		inst.buffer(d)
		return
	}
	switch {
	case d.instSeq <= inst.lastInst:
		// Duplicate or late.
	case d.instSeq == inst.lastInst+1:
		ch, ok := inst.apply(&d)
		if ok {
			b.l.Change(c.id, inst, ch)
		}
	default:
		inst.Status = Gap
		inst.Orders = nil
		b.l.Clear(c.id, inst)
		inst.buffer(d)
	}
}

func (c *channel) inst(id uint32) *Instrument {
	inst := c.insts[id]
	if inst == nil {
		inst = &Instrument{ID: id, minAnchor: c.floor}
		c.insts[id] = inst
	}
	return inst
}

func (inst *Instrument) buffer(d delta) {
	if len(inst.buf) >= maxBuffered {
		// The oldest half could only matter to a snapshot older than every one still to come.
		inst.buf = append(inst.buf[:0], inst.buf[maxBuffered/2:]...)
	}
	inst.buf = append(inst.buf, d)
}

// apply updates the book and trackers; ok is false when the delta named an order the book lacks.
func (inst *Instrument) apply(d *delta) (Change, bool) {
	inst.lastMkt, inst.lastInst = d.seq, d.instSeq
	switch d.typ {
	case wire.TypeOrderAdd:
		a := d.add
		o := Order{ID: a.OrderID, Side: a.Side, Flags: a.OrderFlags, EnterTs: a.EnterTimestamp, Price: a.Price, Qty: a.Quantity}
		inst.Orders[o.ID] = o
		inst.LastTs = a.EnterTimestamp
		return Change{Order: o, Ts: a.EnterTimestamp}, true
	case wire.TypeOrderCancel:
		o, ok := inst.Orders[d.cancel.OrderID]
		inst.LastTs = d.cancel.Timestamp
		if !ok {
			return Change{}, false
		}
		delete(inst.Orders, o.ID)
		return Change{Deleted: true, Order: o, Ts: d.cancel.Timestamp}, true
	default:
		e := d.exec
		o, ok := inst.Orders[e.OrderID]
		inst.LastTs = e.Timestamp
		if !ok {
			return Change{}, false
		}
		if e.ExecFlags&wire.ExecFlagFullFill != 0 || e.ExecQuantity >= o.Qty {
			delete(inst.Orders, o.ID)
			o.Qty = 0
			return Change{Deleted: true, Order: o, Ts: e.Timestamp}, true
		}
		o.Qty -= e.ExecQuantity
		inst.Orders[o.ID] = o
		return Change{Order: o, Ts: e.Timestamp}, true
	}
}

func (b *Books) snapshot(c *channel, typ uint8, msg []byte) {
	switch typ {
	case wire.TypeSnapshotBegin:
		m, err := wire.DecodeSnapshotBegin(msg)
		if err != nil {
			return
		}
		if c.openInst != nil && c.openInst.ID != m.InstrumentID {
			b.fail(c, c.openInst) // groups never interleave within a channel, so the old one is lost
		}
		inst := c.inst(m.InstrumentID)
		c.openInst = nil
		// A quiet instrument's last delta predates most anchors, so only a delta we never applied
		// means we are behind.
		if inst.Status == Ready && (m.LastInstrumentSeq <= inst.lastInst || m.AnchorSeq > c.lastSeq[wire.PortMktdata]) {
			return
		}
		if m.AnchorSeq < inst.minAnchor {
			return // in flight before an InstrumentReset
		}
		if inst.Status == Ready {
			// Behind without a visible gap: re-bootstrap, buffering deltas until the snapshot ends.
			b.l.Clear(c.id, inst)
		}
		inst.Orders, inst.Status = nil, BuildingSnapshot
		inst.snap = &openSnap{
			id: m.SnapshotID, total: m.TotalOrders, lastInst: m.LastInstrumentSeq, anchor: m.AnchorSeq,
			ts: m.Timestamp, orders: make(map[uint64]Order, min(m.TotalOrders, 1<<12)),
		}
		c.openInst = inst
	case wire.TypeSnapshotOrder:
		m, err := wire.DecodeSnapshotOrder(msg)
		inst := c.openInst
		if err != nil || inst == nil || inst.snap == nil || m.SnapshotID != inst.snap.id {
			return
		}
		inst.snap.orders[m.OrderID] = Order{
			ID: m.OrderID, Side: m.Side, Flags: m.OrderFlags, EnterTs: m.EnterTimestamp, Price: m.Price, Qty: m.Quantity,
		}
		inst.snap.got++
	case wire.TypeSnapshotEnd:
		m, err := wire.DecodeSnapshotEnd(msg)
		if err != nil {
			return
		}
		inst := c.insts[m.InstrumentID]
		if inst == nil || inst.snap == nil {
			return
		}
		s := inst.snap
		if m.SnapshotID != s.id || m.AnchorSeq != s.anchor || s.got != s.total || int(s.got) != len(s.orders) {
			b.fail(c, inst)
			return
		}
		b.complete(c, inst)
	}
}

// complete installs a finished snapshot and replays the buffered deltas after its anchor.
func (b *Books) complete(c *channel, inst *Instrument) {
	s := inst.snap
	inst.snap, c.openInst = nil, nil
	inst.Orders, inst.lastMkt, inst.lastInst, inst.LastTs, inst.anchor = s.orders, s.anchor, s.lastInst, s.ts, s.anchor
	buf := inst.buf
	inst.buf = nil
	for i := range buf {
		d := &buf[i]
		if d.seq <= s.anchor || d.instSeq <= inst.lastInst {
			continue
		}
		if d.instSeq != inst.lastInst+1 {
			// Keep the rest: a later snapshot past the hole still needs them.
			inst.Orders, inst.Status, inst.buf = nil, AwaitingSnapshot, append([]delta(nil), buf[i:]...)
			return
		}
		inst.apply(d)
	}
	inst.Status, inst.minAnchor = Ready, 0
	b.l.Rebaseline(c.id, inst)
}

func (b *Books) fail(c *channel, inst *Instrument) {
	if c.openInst == inst {
		c.openInst = nil
	}
	inst.snap = nil
	if inst.Status == Ready {
		b.l.Clear(c.id, inst)
	}
	inst.Orders, inst.Status = nil, AwaitingSnapshot
}

func (b *Books) instrumentReset(c *channel, m wire.InstrumentReset) {
	inst := c.inst(m.InstrumentID)
	if inst.Status == Ready && m.NewAnchorSeq <= inst.anchor {
		return // the snapshot we hold was captured after the reset
	}
	b.restart(c, inst, m.NewAnchorSeq)
	kept := inst.buf[:0]
	for i := range inst.buf {
		if inst.buf[i].seq > m.NewAnchorSeq {
			kept = append(kept, inst.buf[i])
		}
	}
	inst.buf = kept
}

// invalidate restarts every book after a mktdata frame gap: a lost InstrumentReset or quiet market's
// last delta passes every per-instrument check, so only a snapshot anchored past the gap is trusted.
func (b *Books) invalidate(c *channel, seq uint64) {
	c.floor = max(c.floor, seq-1) // a snapshot anchored at seq-1 already covers the lost frames
	for _, inst := range c.insts {
		b.restart(c, inst, c.floor)
	}
}

func (b *Books) restart(c *channel, inst *Instrument, minAnchor uint64) {
	if inst.Status == Ready {
		b.l.Clear(c.id, inst)
	}
	inst.minAnchor = max(inst.minAnchor, minAnchor)
	if inst.snap != nil && inst.snap.anchor >= inst.minAnchor {
		inst.Orders, inst.Status = nil, BuildingSnapshot // the open snapshot already covers the loss
		return
	}
	if c.openInst == inst {
		c.openInst = nil
	}
	inst.snap, inst.Orders, inst.Status = nil, nil, AwaitingSnapshot
}

// channelReset discards the channel's books and sequence state, as a Reset Count change requires.
func (b *Books) channelReset(c *channel) {
	b.l.Reset(c.id)
	for _, inst := range c.insts {
		if inst.Status == Ready {
			b.l.Clear(c.id, inst)
		}
	}
	insts := map[uint32]*Instrument{}
	for id, inst := range c.insts {
		if inst.Def != nil { // an Instrument ID keeps its meaning across sessions
			insts[id] = &Instrument{ID: id, Def: inst.Def}
		}
	}
	*c = channel{id: c.id, insts: insts}
}
