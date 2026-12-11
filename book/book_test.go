// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package book

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

type rec struct{ events []string }

func (r *rec) Definition(ch uint8, i *Instrument) {
	r.events = append(r.events, fmt.Sprintf("def %d/%d", ch, i.ID))
}

func (r *rec) Rebaseline(ch uint8, i *Instrument) {
	r.events = append(r.events, fmt.Sprintf("rebaseline %d/%d %s", ch, i.ID, orders(i)))
}

func (r *rec) Clear(ch uint8, i *Instrument) {
	r.events = append(r.events, fmt.Sprintf("clear %d/%d", ch, i.ID))
}

func (r *rec) Change(ch uint8, i *Instrument, c Change) {
	r.events = append(r.events, fmt.Sprintf("change %d/%d %d:%d del=%v", ch, i.ID, c.Order.ID, c.Order.Qty, c.Deleted))
}
func (r *rec) Reset(ch uint8) { r.events = append(r.events, fmt.Sprintf("reset %d", ch)) }

func (r *rec) Trade(_ uint8, t wire.Trade) {
	r.events = append(r.events, fmt.Sprintf("trade %d", t.TradeID))
}
func (r *rec) Boundary(uint8, wire.BatchBoundary) {}
func (r *rec) FrameEnd(uint8)                     {}

func (r *rec) take() []string { e := r.events; r.events = nil; return e }

func orders(i *Instrument) string {
	var s []string
	for _, o := range i.Orders {
		s = append(s, fmt.Sprintf("%d:%d", o.ID, o.Qty))
	}
	slices.Sort(s)
	return "[" + strings.Join(s, " ") + "]"
}

// feed drives Books with frames from three writers, one per port, like a publisher.
type feed struct {
	t *testing.T
	b *Books
	r *rec
	w [wire.NumPorts]*wiretest.FrameWriter
}

func newFeed(t *testing.T) *feed {
	t.Helper()
	f := &feed{t: t, r: &rec{}}
	f.b = New(f.r)
	for p := range f.w {
		f.w[p] = wiretest.NewFrameWriter(1, wire.Port(p))
	}
	return f
}

// send emits msgs as one frame on port and returns that frame's sequence number.
func (f *feed) send(port wire.Port, msgs ...wire.Message) uint64 {
	f.t.Helper()
	seq := f.w[port].NextSeq()
	for _, m := range msgs {
		if out := f.w[port].Add(m); out != nil {
			f.t.Fatal("frame overflow in test")
		}
	}
	for _, fr := range f.w[port].Flush() {
		if err := f.b.Frame(port, fr); err != nil {
			f.t.Fatal(err)
		}
	}
	return seq
}

func add(seq uint32, id, qty uint64) wire.OrderAdd {
	return wire.OrderAdd{InstrumentID: 7, PerInstrumentSeq: seq, OrderID: id, Price: 100, Quantity: qty}
}

func snap(f *feed, anchor uint64, lastInst, sid uint32, os ...wire.SnapshotOrder) {
	msgs := []wire.Message{wire.SnapshotBegin{InstrumentID: 7, AnchorSeq: anchor, TotalOrders: uint32(len(os)), SnapshotID: sid, LastInstrumentSeq: lastInst}}
	for _, o := range os {
		o.SnapshotID = sid
		msgs = append(msgs, o)
	}
	msgs = append(msgs, wire.SnapshotEnd{InstrumentID: 7, AnchorSeq: anchor, SnapshotID: sid})
	f.send(wire.PortSnapshot, msgs...)
}

func want(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("events\n got %q\nwant %q", got, want)
	}
}

func TestColdStartReplaysBufferedDeltas(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortRefdata, wire.InstrumentDefinition{InstrumentID: 7})
	want(t, f.r.take(), "def 1/7")
	s1 := f.send(wire.PortMktdata, add(1, 10, 5))     // in the snapshot
	f.send(wire.PortMktdata, add(2, 11, 6))           // after the anchor: replayed
	f.send(wire.PortMktdata, wire.Trade{TradeID: 99}) // trades flow regardless of book state
	want(t, f.r.take(), "trade 99")
	snap(f, s1, 1, 1, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take(), "rebaseline 1/7 [10:5 11:6]")

	f.send(wire.PortMktdata,
		wire.OrderExecute{InstrumentID: 7, PerInstrumentSeq: 3, OrderID: 10, ExecQuantity: 2},
		wire.OrderCancel{InstrumentID: 7, PerInstrumentSeq: 4, OrderID: 11},
		wire.OrderExecute{InstrumentID: 7, PerInstrumentSeq: 5, OrderID: 10, ExecQuantity: 3, ExecFlags: wire.ExecFlagFullFill},
		wire.OrderCancel{InstrumentID: 7, PerInstrumentSeq: 6, OrderID: 404}, // unknown: silently dropped
	)
	want(t, f.r.take(), "change 1/7 10:3 del=false", "change 1/7 11:6 del=true", "change 1/7 10:0 del=true")

	// A round-robin snapshot we are already past is ignored.
	snap(f, s1, 1, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take())
	if f.b.channels[1].insts[7].Status != Ready {
		t.Fatal("left ready state")
	}
}

func TestGapRecovery(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.r.take()
	f.send(wire.PortMktdata, add(1, 10, 5))
	f.send(wire.PortMktdata, add(3, 12, 5)) // seq 2 was lost
	want(t, f.r.take(), "change 1/7 10:5 del=false", "clear 1/7")
	s := f.send(wire.PortMktdata, add(4, 13, 1))
	snap(f, s, 4, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5}, wire.SnapshotOrder{OrderID: 11, Quantity: 5},
		wire.SnapshotOrder{OrderID: 12, Quantity: 5}, wire.SnapshotOrder{OrderID: 13, Quantity: 1})
	want(t, f.r.take(), "rebaseline 1/7 [10:5 11:5 12:5 13:1]")
}

func TestSnapshotWhileReadyAndBehind(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.r.take()
	f.w[wire.PortMktdata].Add(add(1, 10, 5))
	f.w[wire.PortMktdata].Flush() // lost frame that held the instrument's only delta
	s := f.send(wire.PortMktdata, wire.Heartbeat{})
	snap(f, s, 1, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take(), "clear 1/7", "rebaseline 1/7 [10:5]")
}

func TestRebootstrapDropsClearedOrders(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	s := f.send(wire.PortMktdata, wire.Heartbeat{})
	f.r.take()
	f.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 7, AnchorSeq: s, TotalOrders: 1, SnapshotID: 2, LastInstrumentSeq: 3})
	want(t, f.r.take(), "clear 1/7")
	if inst := f.b.Instrument(1, 7); inst.Orders != nil {
		t.Fatalf("cleared book still holds %s", orders(inst))
	}
}

func TestChannelResetKeepsDefinitions(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortRefdata, wire.InstrumentDefinition{InstrumentID: 7})
	snap(f, 0, 0, 1)
	for p := range f.w {
		f.w[p].Reset(1)
	}
	f.send(wire.PortMktdata, wire.Heartbeat{})
	inst := f.b.Instrument(1, 7)
	if inst == nil || inst.Def == nil || inst.Status != AwaitingSnapshot || inst.Orders != nil {
		t.Fatalf("after a channel reset: %+v", inst)
	}
}

func TestStragglerOfReplacedSessionIgnored(t *testing.T) {
	f := newFeed(t)
	frame := func(reset uint8, ts uint64) []byte {
		b := wiretest.NewFrameWriter(1, wire.PortRefdata).Frame(wire.InstrumentDefinition{InstrumentID: 7})
		h, _, _ := wire.ParseFrame(b)
		h.ResetCount, h.SendTsNs = reset, ts
		wiretest.PutFrameHeader(wire.MagicMBO, b, h)
		return b
	}
	for _, fr := range [][]byte{frame(5, 100), frame(6, 200), frame(5, 150), frame(6, 201)} {
		if err := f.b.Frame(wire.PortRefdata, fr); err != nil {
			t.Fatal(err)
		}
	}
	want(t, f.r.take(), "def 1/7", "reset 1", "def 1/7") // the last frame repeats Seq 0: a duplicate
}

func TestInvalidPort(t *testing.T) {
	f := newFeed(t)
	fr := f.w[wire.PortMktdata].Frame(wire.Heartbeat{})
	if err := f.b.Frame(wire.Port(wire.NumPorts), fr); !errors.Is(err, ErrPort) {
		t.Fatalf("Frame = %v, want ErrPort", err)
	}
	h, body, _ := wire.ParseFrame(fr)
	f.b.Apply(wire.Port(wire.NumPorts), h, body)
}

func TestInstrumentResetIgnoresStaleSnapshot(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.send(wire.PortMktdata, add(1, 10, 5))
	f.r.take()
	reset := f.w[wire.PortMktdata].NextSeq()
	f.send(wire.PortMktdata, wire.InstrumentReset{InstrumentID: 7, NewAnchorSeq: reset})
	want(t, f.r.take(), "clear 1/7")
	snap(f, reset-1, 1, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5}) // captured before the reset
	want(t, f.r.take())
	snap(f, reset, 0, 3, wire.SnapshotOrder{OrderID: 20, Quantity: 1})
	want(t, f.r.take(), "rebaseline 1/7 [20:1]")
}

func TestBadSnapshotsAreDiscarded(t *testing.T) {
	f := newFeed(t)
	// Total Orders says 2, one arrives.
	f.send(wire.PortSnapshot,
		wire.SnapshotBegin{InstrumentID: 7, TotalOrders: 2, SnapshotID: 1},
		wire.SnapshotOrder{SnapshotID: 1, OrderID: 1},
		wire.SnapshotOrder{SnapshotID: 9, OrderID: 2}, // wrong snapshot id: discarded
		wire.SnapshotEnd{InstrumentID: 7, SnapshotID: 1})
	want(t, f.r.take())
	// A snapshot-port gap mid-group invalidates it.
	f.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 7, TotalOrders: 1, SnapshotID: 2})
	f.w[wire.PortSnapshot].Add(wire.SnapshotOrder{SnapshotID: 2, OrderID: 1})
	f.w[wire.PortSnapshot].Flush() // lost
	f.send(wire.PortSnapshot, wire.SnapshotEnd{InstrumentID: 7, SnapshotID: 2})
	want(t, f.r.take())
	if st := f.b.channels[1].insts[7].Status; st != AwaitingSnapshot {
		t.Fatalf("status %d", st)
	}
}

func TestReplayGapRevertsToAwaiting(t *testing.T) {
	f := newFeed(t)
	s := f.send(wire.PortMktdata, add(1, 10, 5))
	f.send(wire.PortMktdata, add(3, 11, 5)) // 2 missing after the anchor
	f.send(wire.PortMktdata, add(4, 12, 5))
	snap(f, s, 1, 1, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take())
	if st := f.b.channels[1].insts[7].Status; st != AwaitingSnapshot {
		t.Fatalf("status %d", st)
	}
	// The deltas past the hole survive for the next snapshot, which covers seq 3 and needs seq 4.
	s3 := s + 1
	snap(f, s3, 3, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5}, wire.SnapshotOrder{OrderID: 11, Quantity: 5})
	want(t, f.r.take(), "rebaseline 1/7 [10:5 11:5 12:5]")
}

func TestQuietReadyInstrumentKeepsItsBook(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.send(wire.PortMktdata, add(1, 10, 5))
	f.r.take()
	var s uint64
	for range 5 {
		s = f.send(wire.PortMktdata, wire.Heartbeat{}) // other instruments' traffic moves the channel on
	}
	snap(f, s, 1, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take())
}

func TestHugeTotalOrdersDoesNotPreallocate(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 7, TotalOrders: 1 << 31, SnapshotID: 1})
	if st := f.b.channels[1].insts[7].Status; st != BuildingSnapshot {
		t.Fatalf("status %d", st)
	}
}

func TestChannelResetAndDuplicates(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.r.take()
	w := f.w[wire.PortMktdata]
	w.Add(add(1, 10, 5))
	fr := w.Flush()[0]
	_ = f.b.Frame(wire.PortMktdata, fr)
	_ = f.b.Frame(wire.PortMktdata, fr) // duplicate frame
	want(t, f.r.take(), "change 1/7 10:5 del=false")

	for p := range f.w {
		f.w[p].Reset(1)
	}
	f.send(wire.PortMktdata, wire.Heartbeat{})
	want(t, f.r.take(), "reset 1", "clear 1/7") // reset first: the clears belong to the new session
	if len(f.b.channels[1].insts) != 0 {
		t.Fatal("state survived a channel reset")
	}
	n := 0
	f.b.Each(func(uint8, *Instrument) { n++ })
	if n != 0 {
		t.Fatal(n)
	}
	if err := f.b.Frame(wire.PortMktdata, []byte("junk")); err == nil {
		t.Fatal("junk accepted")
	}
}

func TestMktdataGapRestartsQuietBooks(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.send(wire.PortMktdata, add(1, 10, 5))
	f.r.take()
	lost := f.w[wire.PortMktdata].NextSeq()
	f.w[wire.PortMktdata].Add(wire.OrderCancel{InstrumentID: 7, PerInstrumentSeq: 2, OrderID: 10})
	f.w[wire.PortMktdata].Flush() // lost: the instrument may never trade again to reveal it
	f.send(wire.PortMktdata, wire.Heartbeat{})
	want(t, f.r.take(), "clear 1/7")
	snap(f, lost-1, 1, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5}) // anchored before the hole: stale
	want(t, f.r.take())
	snap(f, lost+1, 2, 3)
	want(t, f.r.take(), "rebaseline 1/7 []")
}

func TestSnapshotAheadOfMktdataKeepsReadyBook(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	s := f.send(wire.PortMktdata, add(1, 10, 5))
	f.r.take()
	snap(f, s+1, 2, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5}) // its anchor frame has not arrived yet
	want(t, f.r.take())
}

func TestGapRecoversFromSnapshotAnchoredJustBeforeIt(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	f.r.take()
	f.w[wire.PortMktdata].Add(add(1, 10, 5))
	lost := f.w[wire.PortMktdata].NextSeq()
	f.w[wire.PortMktdata].Flush()
	f.send(wire.PortMktdata, add(2, 11, 5))
	want(t, f.r.take(), "clear 1/7")
	snap(f, lost, 1, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take(), "rebaseline 1/7 [10:5 11:5]")
}

func TestFirstMktdataFrameRevealsMissedFrames(t *testing.T) {
	f := newFeed(t)
	snap(f, 3, 0, 1) // ready before any mktdata: frames 4.. are still to come
	f.r.take()
	for range 6 {
		f.w[wire.PortMktdata].Add(wire.Heartbeat{})
		f.w[wire.PortMktdata].Flush()
	}
	f.send(wire.PortMktdata, wire.Heartbeat{}) // seq 6; 4 and 5 never arrived
	want(t, f.r.take(), "clear 1/7")
}

func TestStaleInstrumentResetIsIgnored(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	snap(f, 5, 0, 1) // captured after a reset at 1 whose frame has not been processed (pretend lag)
	f.r.take()
	f.b.Instrument(1, 7).lastMkt = 5
	f.b.instrumentReset(f.b.channels[1], wire.InstrumentReset{InstrumentID: 7, NewAnchorSeq: 1})
	want(t, f.r.take())
}

func TestResetInSameFrameAsDeltaClears(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	snap(f, 0, 0, 1)
	f.r.take()
	seq := f.w[wire.PortMktdata].NextSeq()
	f.send(wire.PortMktdata, add(1, 10, 5), wire.InstrumentReset{InstrumentID: 7, NewAnchorSeq: seq})
	want(t, f.r.take(), "change 1/7 10:5 del=false", "clear 1/7")
}

func TestFirstMktdataFrameRejectsOlderOpenSnapshot(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 7, SnapshotID: 1})
	for range 2 {
		f.w[wire.PortMktdata].Add(add(1, 10, 5))
		f.w[wire.PortMktdata].Flush() // never received
	}
	f.send(wire.PortMktdata, wire.Heartbeat{})
	f.send(wire.PortSnapshot, wire.SnapshotEnd{InstrumentID: 7, SnapshotID: 1})
	want(t, f.r.take())
	if st := f.b.Instrument(1, 7).Status; st == Ready {
		t.Fatal("stale snapshot made the book ready")
	}
}

func TestMalformedMktdataBodyRestartsBooks(t *testing.T) {
	f := newFeed(t)
	snap(f, 0, 0, 1)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	f.r.take()
	w := wiretest.NewFrameWriter(1, wire.PortMktdata)
	w.Reset(0)
	for range 2 {
		w.Add(wire.Heartbeat{})
		w.Flush()
	}
	w.Add(wire.Heartbeat{})
	fr := w.Flush()[0]
	fr[wire.FrameHeaderLen+1] = 200 // message length runs past the frame
	if err := f.b.Frame(wire.PortMktdata, fr); err != nil {
		t.Fatal(err)
	}
	want(t, f.r.take(), "clear 1/7")
}

func TestNewInstrumentInheritsChannelFloor(t *testing.T) {
	f := newFeed(t)
	for range 2 {
		f.w[wire.PortMktdata].Add(add(1, 10, 5))
		f.w[wire.PortMktdata].Flush() // never received
	}
	f.send(wire.PortMktdata, wire.Heartbeat{}) // first frame seen is seq 2
	snap(f, 0, 0, 1)                           // instrument 7 is new, but its snapshot predates frame 1
	want(t, f.r.take())
}

func TestPartlyAppliedFrameNeedsLaterAnchor(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	snap(f, 0, 0, 1)
	f.r.take()
	w := f.w[wire.PortMktdata]
	seq := w.NextSeq()
	w.Add(add(1, 10, 5))
	w.Add(wire.Heartbeat{})
	fr := w.Flush()[0]
	fr[wire.FrameHeaderLen+wire.LenOrderAdd+1] = 200 // the second message runs past the frame
	_ = f.b.Frame(wire.PortMktdata, fr)
	want(t, f.r.take(), "change 1/7 10:5 del=false", "clear 1/7")
	snap(f, seq-1, 0, 2) // taken before the add: must not be trusted
	want(t, f.r.take())
	snap(f, seq, 1, 3, wire.SnapshotOrder{OrderID: 10, Quantity: 5})
	want(t, f.r.take(), "rebaseline 1/7 [10:5]")
}

func TestUnreadableResetRestartsBooks(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	snap(f, 0, 0, 1)
	f.r.take()
	w := f.w[wire.PortMktdata]
	w.Add(wire.InstrumentReset{InstrumentID: 7, NewAnchorSeq: w.NextSeq()})
	fr := w.Flush()[0]
	fr[wire.FrameHeaderLen+1] = 8 // declared shorter than its 28-byte layout
	_ = f.b.Frame(wire.PortMktdata, fr)
	want(t, f.r.take(), "clear 1/7")
}

func TestResetKeepsOpenSnapshotAnchoredAfterIt(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	reset := f.w[wire.PortMktdata].NextSeq()
	f.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 7, AnchorSeq: reset, TotalOrders: 1, SnapshotID: 1})
	f.send(wire.PortMktdata, wire.InstrumentReset{InstrumentID: 7, NewAnchorSeq: reset})
	f.send(wire.PortSnapshot, wire.SnapshotOrder{SnapshotID: 1, OrderID: 1, Quantity: 2},
		wire.SnapshotEnd{InstrumentID: 7, AnchorSeq: reset, SnapshotID: 1})
	want(t, f.r.take(), "rebaseline 1/7 [1:2]")
}

func TestGapKeepsOpenSnapshotThatCoversIt(t *testing.T) {
	f := newFeed(t)
	f.send(wire.PortMktdata, wire.Heartbeat{})
	anchor := f.w[wire.PortMktdata].NextSeq() + 5
	f.send(wire.PortSnapshot, wire.SnapshotBegin{InstrumentID: 7, AnchorSeq: anchor, TotalOrders: 1, SnapshotID: 1})
	f.w[wire.PortMktdata].Add(wire.Heartbeat{})
	f.w[wire.PortMktdata].Flush() // lost, but before the anchor
	for range 6 {
		f.send(wire.PortMktdata, wire.Heartbeat{})
	}
	f.send(wire.PortSnapshot, wire.SnapshotOrder{SnapshotID: 1, OrderID: 1, Quantity: 2},
		wire.SnapshotEnd{InstrumentID: 7, AnchorSeq: anchor, SnapshotID: 1})
	want(t, f.r.take(), "rebaseline 1/7 [1:2]")
}

// A relay replay on join (?replay=1): mktdata from somewhere mid-session, the snapshots anchored inside that
// span arriving after a few of its frames (the publisher batches them), definitions, then live. Every book
// is ready from the replay alone; a snapshot anchored before the replay's first frame is not trusted.
func TestReplayOnJoinMidSession(t *testing.T) {
	f := newFeed(t)
	for range 100 { // frames this customer never sees: it joined later
		f.w[wire.PortMktdata].Add(wire.Heartbeat{})
		f.w[wire.PortMktdata].Flush()
	}
	f.send(wire.PortRefdata, wire.InstrumentDefinition{InstrumentID: 7})
	f.r.take()
	f.send(wire.PortMktdata, add(1, 10, 5)) // seq 100, the replay's first mktdata frame
	stale := uint64(98)                     // anchored before it
	anchor := f.send(wire.PortMktdata, add(2, 11, 6))
	f.send(wire.PortMktdata, add(3, 12, 7)) // after the anchor
	snap(f, stale, 0, 1)                    // cannot be trusted: frame 99 was never seen
	want(t, f.r.take())
	snap(f, anchor, 2, 2, wire.SnapshotOrder{OrderID: 10, Quantity: 5}, wire.SnapshotOrder{OrderID: 11, Quantity: 6})
	want(t, f.r.take(), "rebaseline 1/7 [10:5 11:6 12:7]")
	f.send(wire.PortMktdata, add(4, 13, 8)) // live
	want(t, f.r.take(), "change 1/7 13:8 del=false")
}
