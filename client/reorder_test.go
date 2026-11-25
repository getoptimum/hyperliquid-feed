package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/getoptimum/hyperliquid-feed/book"
	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

// frames returns n consecutive mktdata frames of channel 1 with Reset Count reset.
func frames(n int, reset uint8) [][]byte {
	w := wiretest.NewFrameWriter(1, wire.PortMktdata)
	w.ResetCount = reset
	out := make([][]byte, n)
	for i := range out {
		out[i] = w.Frame(wire.BatchBoundary{BatchID: uint32(i)})
	}
	return out
}

func seqOf(f []byte) string {
	h, _ := header(f)
	return fmt.Sprintf("%d:%d", h.ResetCount, h.Seq)
}

func newTestReorderer(wait time.Duration) (*reorderer, *clock, *[]string) {
	c := &clock{t: time.Unix(0, 0)}
	var got []string
	r := newReorderer(wait, func(_ wire.Port, f []byte) error { got = append(got, seqOf(f)); return nil })
	r.now = c.now
	return r, c, &got
}

func pushAll(t *testing.T, r *reorderer, fs ...[]byte) {
	t.Helper()
	for _, f := range fs {
		if err := r.push(wire.PortMktdata, f); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReorder(t *testing.T) {
	f := frames(5, 0)
	g := frames(2, 1)
	for _, tc := range []struct {
		name string
		run  func(r *reorderer, c *clock)
		want []string
	}{
		{
			"gap fills", func(r *reorderer, _ *clock) { pushAll(t, r, f[0], f[2], f[3], f[1]) },
			[]string{"0:0", "0:1", "0:2", "0:3"},
		},
		{
			"behind passes through", func(r *reorderer, _ *clock) { pushAll(t, r, f[2], f[0], f[3]) },
			[]string{"0:2", "0:0", "0:3"},
		},
		{"gap given up after wait", func(r *reorderer, c *clock) {
			pushAll(t, r, f[0], f[2])
			c.t = c.t.Add(2 * time.Millisecond)
			pushAll(t, r, f[4], f[1])
		}, []string{"0:0", "0:2", "0:1"}},
		{"second gap waits anew", func(r *reorderer, c *clock) {
			pushAll(t, r, f[0], f[2], f[4])
			c.t = c.t.Add(2 * time.Millisecond)
			pushAll(t, r, f[0])
		}, []string{"0:0", "0:0", "0:2"}},
		{
			"reset count change releases", func(r *reorderer, _ *clock) { pushAll(t, r, f[0], f[2], g[0], g[1]) },
			[]string{"0:0", "0:2", "1:0", "1:1"},
		},
		{"flush", func(r *reorderer, _ *clock) {
			pushAll(t, r, f[0], f[3], f[2])
			_ = r.flush()
		}, []string{"0:0", "0:2", "0:3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, got := newTestReorderer(time.Millisecond)
			tc.run(r, c)
			if !slices.Equal(*got, tc.want) {
				t.Fatalf("got %v, want %v", *got, tc.want)
			}
		})
	}
}

func TestReorderCap(t *testing.T) {
	r, _, got := newTestReorderer(time.Hour)
	f := frames(maxHeld+3, 0)
	pushAll(t, r, f[0])
	pushAll(t, r, f[2:]...)
	if len(*got) != len(f)-1 || r.pending != 0 {
		t.Fatalf("%d frames out, %d lines pending; want %d, 0", len(*got), r.pending, len(f)-1)
	}
}

func TestReorderPortsIndependent(t *testing.T) {
	r, _, got := newTestReorderer(time.Hour)
	f := frames(3, 0)
	ref := wiretest.NewFrameWriter(1, wire.PortRefdata).Frame(wire.BatchBoundary{})
	pushAll(t, r, f[0], f[2])
	if err := r.push(wire.PortRefdata, ref); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(*got, []string{"0:0", "0:0"}) {
		t.Fatalf("got %v; a mktdata gap must not hold refdata", *got)
	}
}

type bookRec struct{ clears, changes int }

func (*bookRec) Definition(uint8, *book.Instrument)            {}
func (*bookRec) Rebaseline(uint8, *book.Instrument)            {}
func (r *bookRec) Clear(uint8, *book.Instrument)               { r.clears++ }
func (r *bookRec) Change(uint8, *book.Instrument, book.Change) { r.changes++ }
func (*bookRec) Reset(uint8)                                   {}
func (*bookRec) Trade(uint8, wire.Trade)                       {}
func (*bookRec) Boundary(uint8, wire.BatchBoundary)            {}
func (*bookRec) FrameEnd(uint8)                                {}

// TestSubscribeReordersForBook: one frame overtaking another must not cost a ready book a resync.
func TestSubscribeReordersForBook(t *testing.T) {
	mkt := wiretest.NewFrameWriter(1, wire.PortMktdata)
	add := func(instSeq uint32, id uint64) []byte {
		return mkt.Frame(wire.OrderAdd{InstrumentID: 1, PerInstrumentSeq: instSeq, OrderID: id, Price: 100, Quantity: 2})
	}
	m0, m1, m2 := add(1, 7), add(2, 8), add(3, 9)
	snap := wiretest.NewFrameWriter(1, wire.PortSnapshot).Frame(
		wire.SnapshotBegin{InstrumentID: 1, AnchorSeq: 0, TotalOrders: 1, SnapshotID: 1, LastInstrumentSeq: 1},
		wire.SnapshotOrder{SnapshotID: 1, OrderID: 7, Price: 100, Quantity: 2},
		wire.SnapshotEnd{InstrumentID: 1, AnchorSeq: 0, SnapshotID: 1},
	)
	msg := func(p wire.Port, f []byte) []byte { return wiretest.AppendContainer(nil, p, f) }
	payload := [][]byte{msg(wire.PortMktdata, m0), msg(wire.PortSnapshot, snap), msg(wire.PortMktdata, m2), msg(wire.PortMktdata, m1)}

	for _, tc := range []struct {
		wait       time.Duration
		wantClears int
	}{{0, 0}, {-1, 1}} {
		s := &server{deflate: true, echo: "bearer." + testKey, payload: payload}
		url := s.start(t)
		rec := &bookRec{}
		b := book.New(rec)
		n := 0
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := Subscribe(ctx, Options{
			URL: url, Key: testKey, ReorderWait: tc.wait,
			OnFrame: func(p wire.Port, f []byte) error {
				_ = b.Frame(p, f)
				n++
				if n == len(payload) {
					return errStop
				}
				return nil
			},
		})
		cancel()
		if !errors.Is(err, errStop) {
			t.Fatalf("wait %v: Subscribe = %v", tc.wait, err)
		}
		if rec.clears != tc.wantClears {
			t.Fatalf("wait %v: %d clears, want %d", tc.wait, rec.clears, tc.wantClears)
		}
		if tc.wantClears == 0 {
			inst := b.Instrument(1, 1)
			if inst.Status != book.Ready || len(inst.Orders) != 3 || rec.changes != 2 {
				t.Fatalf("status %v, %d orders, %d changes; want ready, 3, 2", inst.Status, len(inst.Orders), rec.changes)
			}
		}
	}
}

// TestSubscribeNoticeReleasesHeld: a notice means messages were skipped, so a held frame goes out.
func TestSubscribeNoticeReleasesHeld(t *testing.T) {
	f := frames(3, 0)
	msg := func(f []byte) []byte { return wiretest.AppendContainer(nil, wire.PortMktdata, f) }
	s := &server{
		deflate: true, echo: "bearer." + testKey,
		payload: [][]byte{msg(f[0]), msg(f[2]), []byte(`{"type":"lag","missed":1}`)},
		text:    map[int]bool{2: true},
	}
	var st Stats
	got, err := collect(t, s.start(t), 2, &st)
	if !errors.Is(err, errStop) || !bytes.Equal(got[1], f[2]) {
		t.Fatalf("Subscribe = %v, %d frames", err, len(got))
	}
	if st.Notices.Load() != 1 || st.Malformed.Load() != 0 {
		t.Fatalf("notices %d, malformed %d; want 1, 0", st.Notices.Load(), st.Malformed.Load())
	}
}
