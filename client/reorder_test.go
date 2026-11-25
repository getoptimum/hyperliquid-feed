package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getoptimum/hyperliquid-feed/book"
	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

// at returns an empty frame of channel 1 with Reset Count reset and Sequence Number seq, sent in
// session order.
func at(reset uint8, seq uint64) []byte { return atTs(reset, seq, uint64(reset)*1e6+seq) }

func atTs(reset uint8, seq, ts uint64) []byte {
	f := make([]byte, wire.FrameHeaderLen)
	wiretest.PutFrameHeader(wire.MagicMBO, f, wire.FrameHeader{
		ChannelID: 1, Seq: seq, SendTsNs: ts, ResetCount: reset, FrameLen: wire.FrameHeaderLen,
	})
	return f
}

type pushed struct {
	port  wire.Port
	frame []byte
}

func mkt(seqs ...uint64) []pushed {
	var ps []pushed
	for _, s := range seqs {
		ps = append(ps, pushed{wire.PortMktdata, at(0, s)})
	}
	return ps
}

func newTestReorderer(wait time.Duration) (*reorderer, *clock, *[]string, *atomic.Uint64) {
	c := &clock{t: time.Unix(0, 0)}
	var got []string
	late := &atomic.Uint64{}
	r := newReorderer(wait, func(p wire.Port, f []byte) error {
		h, _ := header(f)
		got = append(got, fmt.Sprintf("%d/%d:%d", p, h.ResetCount, h.Seq))
		return nil
	}, late)
	r.now = c.now
	return r, c, &got, late
}

func pushAll(t *testing.T, r *reorderer, ps []pushed) {
	t.Helper()
	for _, p := range ps {
		if err := r.push(p.port, p.frame, r.now()); err != nil {
			t.Fatal(err)
		}
	}
}

// step advances the clock and expires gaps, as the session does between messages, then pushes
// frames, then flushes if asked.
type step struct {
	advance time.Duration
	push    []pushed
	flush   bool
}

func TestReorder(t *testing.T) {
	far := uint64(lateWindow + 10)
	for _, tc := range []struct {
		name  string
		steps []step
		want  []string
		late  uint64
	}{
		{"gap fills", []step{{push: mkt(0, 2, 3, 1)}}, []string{"0/0:0", "0/0:1", "0/0:2", "0/0:3"}, 0},
		{"duplicate and behind dropped", []step{{push: mkt(2, 0, 2, 3)}}, []string{"0/0:2", "0/0:3"}, 2},
		{
			"gap given up after wait, then its frame dropped",
			[]step{{push: mkt(0, 2)}, {advance: 2 * time.Millisecond, push: mkt(4, 1)}},
			[]string{"0/0:0", "0/0:2"},
			1,
		},
		{
			"every gap past its wait is given up",
			[]step{{push: mkt(0, 2, 4)}, {advance: 2 * time.Millisecond, push: mkt(5)}},
			[]string{"0/0:0", "0/0:2", "0/0:4", "0/0:5"},
			0,
		},
		{"flush", []step{{push: mkt(0, 3, 2), flush: true}}, []string{"0/0:0", "0/0:2", "0/0:3"}, 0},
		{
			"ports are independent",
			[]step{{push: append(mkt(0, 2), pushed{wire.PortRefdata, at(0, 0)})}},
			[]string{"0/0:0", "1/0:0"},
			0,
		},
		{
			"new reset count releases every port first",
			[]step{{push: []pushed{
				{wire.PortSnapshot, at(0, 0)},
				{wire.PortSnapshot, at(0, 2)},
				{wire.PortMktdata, at(1, 0)},
				{wire.PortSnapshot, at(1, 0)},
			}}},
			[]string{"2/0:0", "2/0:2", "0/1:0", "2/1:0"},
			0,
		},
		{
			"straggler of the replaced session dropped",
			[]step{{push: []pushed{
				{wire.PortMktdata, at(0, 100)},
				{wire.PortMktdata, at(1, 0)},
				{wire.PortMktdata, at(1, 1)},
				{wire.PortSnapshot, at(0, 50)},
				{wire.PortMktdata, at(1, 2)},
			}}},
			[]string{"0/0:100", "0/1:0", "0/1:1", "0/1:2"},
			1,
		},
		{
			"straggler right after connecting dropped",
			[]step{{push: []pushed{{wire.PortMktdata, at(6, 0)}, {wire.PortMktdata, at(5, 900)}, {wire.PortMktdata, at(6, 1)}}}},
			[]string{"0/6:0", "0/6:1"},
			1,
		},
		{
			"lower Reset Count sent later is a new session",
			[]step{{push: []pushed{{wire.PortMktdata, at(5, 3)}, {wire.PortMktdata, atTs(1, 0, 9e6)}}}},
			[]string{"0/5:3", "0/1:0"},
			0,
		},
		{
			"a frame waits at most the wait from its arrival",
			[]step{{push: mkt(4, 7, 10)}, {advance: 900 * time.Microsecond, push: mkt(5, 6)}, {advance: 200 * time.Microsecond, push: mkt(8)}, {push: mkt(9)}},
			[]string{"0/0:4", "0/0:5", "0/0:6", "0/0:7", "0/0:10"},
			2,
		},
		{
			"flush restarts the lines",
			[]step{{push: mkt(0), flush: true}, {push: mkt(1000)}},
			[]string{"0/0:0", "0/0:1000"},
			0,
		},
		{
			"a new session's first frames can be overtaken",
			[]step{{push: []pushed{{wire.PortMktdata, at(0, 9)}, {wire.PortMktdata, at(1, 1)}, {wire.PortSnapshot, at(1, 1)}, {wire.PortMktdata, at(1, 0)}}}},
			[]string{"0/0:9", "0/1:0", "0/1:1"},
			0,
		},
		{
			"the oldest held frame sets the wait",
			[]step{{push: mkt(9, 13)}, {advance: 900 * time.Microsecond, push: mkt(11)}, {advance: 200 * time.Microsecond, push: []pushed{{wire.PortRefdata, at(0, 0)}}}},
			[]string{"0/0:9", "0/0:11", "0/0:13", "1/0:0"},
			0,
		},
		{
			"a second copy of a held frame is a duplicate",
			[]step{{push: mkt(0, 2, 2, 1)}},
			[]string{"0/0:0", "0/0:1", "0/0:2"},
			1,
		},
		{
			"renumbered stream restarts the line",
			[]step{{push: mkt(far, 0, 1)}},
			[]string{fmt.Sprintf("0/0:%d", far), "0/0:0", "0/0:1"},
			0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, got, late := newTestReorderer(time.Millisecond)
			for _, st := range tc.steps {
				if st.advance > 0 {
					c.t = c.t.Add(st.advance)
					if err := r.expire(r.now()); err != nil {
						t.Fatal(err)
					}
				}
				pushAll(t, r, st.push)
				if st.flush {
					if err := r.flush(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !slices.Equal(*got, tc.want) || late.Load() != tc.late {
				t.Fatalf("got %v, %d late; want %v, %d", *got, late.Load(), tc.want, tc.late)
			}
		})
	}
}

func TestReorderCap(t *testing.T) {
	r, _, got, _ := newTestReorderer(time.Hour)
	pushAll(t, r, mkt(0))
	for s := uint64(2); s <= maxHeld+2; s++ {
		pushAll(t, r, mkt(s))
	}
	if _, held := r.deadline(); len(*got) != maxHeld+2 || held {
		t.Fatalf("%d frames out, held %v; want %d, false", len(*got), held, maxHeld+2)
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
	f := [][]byte{at(0, 0), at(0, 1), at(0, 2)}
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

// TestSubscribeGivesUpGapWithoutTraffic: a lost frame must not hold the next one until another message.
func TestSubscribeGivesUpGapWithoutTraffic(t *testing.T) {
	msg := func(f []byte) []byte { return wiretest.AppendContainer(nil, wire.PortMktdata, f) }
	s := &server{deflate: true, echo: "bearer." + testKey, payload: [][]byte{msg(at(0, 0)), msg(at(0, 2))}}
	var st Stats
	start := time.Now()
	got, err := collect(t, s.start(t), 2, &st)
	if !errors.Is(err, errStop) || !bytes.Equal(got[1], at(0, 2)) {
		t.Fatalf("Subscribe = %v, %d frames", err, len(got))
	}
	if d := time.Since(start); d > 500*time.Millisecond || st.Reconnects.Load() != 0 {
		t.Fatalf("held frame released after %s and %d reconnects; want the 2ms wait", d, st.Reconnects.Load())
	}
}

// TestSubscribeSlowOnFrameIsNotIdle: time spent in OnFrame must not count as a silent connection.
func TestSubscribeSlowOnFrameIsNotIdle(t *testing.T) {
	msg := func(f []byte) []byte { return wiretest.AppendContainer(nil, wire.PortMktdata, f) }
	s := &server{deflate: true, echo: "bearer." + testKey, payload: [][]byte{msg(at(0, 0)), msg(at(0, 1)), msg(at(0, 2)), msg(at(0, 3))}}
	var st Stats
	n := 0
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Subscribe(ctx, Options{
		URL: s.start(t), Key: testKey, Stats: &st, IdleTimeout: 100 * time.Millisecond,
		OnFrame: func(wire.Port, []byte) error {
			time.Sleep(150 * time.Millisecond)
			n++
			if n == 4 {
				return errStop
			}
			return nil
		},
	})
	if !errors.Is(err, errStop) || st.Reconnects.Load() != 0 {
		t.Fatalf("Subscribe = %v after %d reconnects; want errStop and none", err, st.Reconnects.Load())
	}
}

func TestSessionReportsNoConnectOnDialFailure(t *testing.T) {
	s := &server{status: http.StatusServiceUnavailable}
	o := &Options{URL: s.start(t), Key: testKey, Stats: &Stats{}, Logger: slog.New(slog.DiscardHandler)}
	if connected, err := session(context.Background(), o); err == nil || !connected.IsZero() {
		t.Fatalf("session = %v, %v; a failed dial must not count toward a stable session", connected, err)
	}
}

func TestReorderDeadlineMovesOnAfterGiveUp(t *testing.T) {
	r, c, got, _ := newTestReorderer(time.Millisecond)
	pushAll(t, r, mkt(4, 6))
	c.t = c.t.Add(500 * time.Microsecond)
	pushAll(t, r, mkt(10))
	c.t = c.t.Add(600 * time.Microsecond)
	if err := r.expire(r.now()); err != nil {
		t.Fatal(err)
	}
	d, ok := r.deadline()
	if want := time.Unix(0, 0).Add(1500 * time.Microsecond); !ok || !d.Equal(want) || len(*got) != 2 {
		t.Fatalf("deadline %v %v after %v; want %v, with seq 10 still held", d, ok, *got, want)
	}
}

// TestSubscribeSlowOnFrameKeepsGap: time in OnFrame must not give up a gap that a frame of the same
// message fills.
func TestSubscribeSlowOnFrameKeepsGap(t *testing.T) {
	var m []byte
	for _, p := range []pushed{{wire.PortMktdata, at(0, 0)}, {wire.PortMktdata, at(0, 2)}, {wire.PortRefdata, at(0, 0)}, {wire.PortMktdata, at(0, 1)}} {
		m = wiretest.AppendContainer(m, p.port, p.frame)
	}
	s := &server{deflate: true, echo: "bearer." + testKey, payload: [][]byte{m}}
	var st Stats
	n := 0
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := Subscribe(ctx, Options{
		URL: s.start(t), Key: testKey, Stats: &st, ReorderWait: time.Millisecond,
		OnFrame: func(p wire.Port, _ []byte) error {
			if p == wire.PortRefdata {
				time.Sleep(5 * time.Millisecond)
			}
			n++
			if n == 4 {
				return errStop
			}
			return nil
		},
	})
	if !errors.Is(err, errStop) || st.Late.Load() != 0 {
		t.Fatalf("Subscribe = %v with %d late; want all 4 frames", err, st.Late.Load())
	}
}

func TestSubscribeReturnsPromptlyOnCancel(t *testing.T) {
	msgs, _ := feed()
	s := &server{deflate: true, echo: "bearer." + testKey, payload: msgs}
	url := s.start(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		done <- Subscribe(ctx, Options{URL: url, Key: testKey, IdleTimeout: time.Minute, OnFrame: func(wire.Port, []byte) error { return nil }})
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Subscribe = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Subscribe still running 2s after cancel")
	}
}

// TestSubscribeBackloggedGivesUpGap: a consumer that always has a message waiting must still give up
// a gap once its deadline passes.
func TestSubscribeBackloggedGivesUpGap(t *testing.T) {
	payload := [][]byte{wiretest.AppendContainer(nil, wire.PortMktdata, at(0, 0))}
	for seq := uint64(2); seq < 202; seq++ {
		m := wiretest.AppendContainer(nil, wire.PortMktdata, at(0, seq))
		payload = append(payload, wiretest.AppendContainer(m, wire.PortRefdata, at(0, seq)))
	}
	s := &server{deflate: true, echo: "bearer." + testKey, payload: payload}
	mkt := 0
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	err := Subscribe(ctx, Options{
		URL: s.start(t), Key: testKey, IdleTimeout: 5 * time.Second, ReorderWait: time.Millisecond,
		OnFrame: func(p wire.Port, _ []byte) error {
			if p == wire.PortRefdata {
				time.Sleep(5 * time.Millisecond) // the consumer keeps a message waiting
				return nil
			}
			mkt++
			if mkt == 2 {
				return errStop
			}
			return nil
		},
	})
	if d := time.Since(start); !errors.Is(err, errStop) || d > 400*time.Millisecond {
		t.Fatalf("Subscribe = %v after %s; the gap must not wait out the backlog", err, d)
	}
}

// TestReorderExpireCutoff: frames still within their wait at the cutoff stay held.
func TestReorderExpireCutoff(t *testing.T) {
	r, c, got, late := newTestReorderer(time.Millisecond)
	pushAll(t, r, mkt(5, 7))
	c.t = c.t.Add(500 * time.Microsecond)
	pushAll(t, r, mkt(10))
	c.t = c.t.Add(time.Second) // the consumer was slow
	if err := r.expire(time.Unix(0, 0).Add(1200 * time.Microsecond)); err != nil {
		t.Fatal(err)
	}
	pushAll(t, r, mkt(8, 9))
	if want := []string{"0/0:5", "0/0:7", "0/0:8", "0/0:9", "0/0:10"}; !slices.Equal(*got, want) || late.Load() != 0 {
		t.Fatalf("got %v, %d late; want %v, 0", *got, late.Load(), want)
	}
}
