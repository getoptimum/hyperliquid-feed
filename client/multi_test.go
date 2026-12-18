package client

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

// stamp sets a frame's Send Timestamp, which tells a late frame of an old session from a new one.
func stamp(f []byte, ts uint64) []byte {
	binary.LittleEndian.PutUint64(f[12:], ts)
	return f
}

func container(port wire.Port, f []byte) []byte { return wiretest.AppendContainer(nil, port, f) }

type delivered struct {
	ch, reset uint8
	port      wire.Port
	seq       uint64
}

// Feed a carries channels 1 and 2 and feed b only channel 2, as hl-mbo and hl-mbo-xyz do during
// the move; channel 2 also changes session midway. Each frame must reach OnFrame once, in order.
func TestSubscribeAllMergesFeeds(t *testing.T) {
	var a, b [][]byte
	ch1 := wiretest.NewFrameWriter(1, wire.PortMktdata)
	ch2 := wiretest.NewFrameWriter(2, wire.PortMktdata)
	for i := range 5 {
		f := container(wire.PortMktdata, stamp(ch2.Frame(wire.Heartbeat{ChannelID: 2}), 1000+uint64(i)))
		a = append(a, container(wire.PortMktdata, ch1.Frame(wire.Heartbeat{ChannelID: 1})), f)
		b = append(b, f)
	}
	ch2.Reset(1)
	for i := range 3 {
		f := container(wire.PortMktdata, stamp(ch2.Frame(wire.Heartbeat{ChannelID: 2}), 2000+uint64(i)))
		a, b = append(a, f), append(b, f)
	}
	const unique, dups = 13, 8

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got []delivered // shared by both feeds without a lock: -race checks SubscribeAll serializes
	var stA, stB Stats
	onFrame := func(port wire.Port, f []byte) error {
		h, _ := header(f)
		got = append(got, delivered{h.ChannelID, h.ResetCount, port, h.Seq})
		return nil
	}
	go func() {
		for stA.Frames.Load()+stB.Frames.Load() < unique+dups && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		cancel() // a frame counted in Frames is fully handled before its session sees ctx end
	}()
	err := SubscribeAll(ctx,
		Options{URL: (&server{deflate: true, echo: "bearer." + testKey, payload: a}).start(t), Key: testKey, Stats: &stA, OnFrame: onFrame},
		Options{URL: (&server{deflate: true, echo: "bearer." + testKey, payload: b}).start(t), Key: testKey, Stats: &stB, OnFrame: onFrame},
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SubscribeAll = %v, want context.Canceled", err)
	}
	if len(got) != unique || stA.Duplicates.Load()+stB.Duplicates.Load() != dups {
		t.Fatalf("delivered %d frames and %d+%d duplicates, want %d and %d", len(got), stA.Duplicates.Load(), stB.Duplicates.Load(), unique, dups)
	}
	next := map[[2]uint8]uint64{}
	for _, d := range got {
		k := [2]uint8{d.ch, d.reset}
		if d.seq != next[k] {
			t.Fatalf("frame %+v out of order, want seq %d", d, next[k])
		}
		next[k]++
	}
}

func TestSubscribeAllNamesRefusedFeed(t *testing.T) {
	msgs, _ := feed()
	ok := (&server{deflate: true, echo: "bearer." + testKey, payload: msgs}).start(t)
	refused := (&server{status: http.StatusUnauthorized}).start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	nop := func(wire.Port, []byte) error { return nil }
	err := SubscribeAll(ctx, Options{URL: ok, Key: testKey, OnFrame: nop}, Options{URL: refused, Key: testKey, OnFrame: nop})
	fe, isFeed := errors.AsType[*FeedError](err)
	if !isFeed || fe.URL != refused || !errors.Is(err, ErrKeyRejected) {
		t.Fatalf("SubscribeAll = %v, want ErrKeyRejected for %s", err, refused)
	}
	if ctx.Err() != nil {
		t.Fatal("SubscribeAll waited for ctx instead of stopping the healthy feed")
	}
	if err := SubscribeAll(ctx); err == nil {
		t.Fatal("SubscribeAll with no feeds succeeded")
	}
}

// The same Sequence Numbers on another magic or port are another stream, not duplicates.
func TestDedupKeys(t *testing.T) {
	d := newDedup()
	mbo := wiretest.NewFrameWriter(2, wire.PortMktdata).Frame(wire.Heartbeat{})
	tobW := wiretest.NewFrameWriter(2, wire.PortMktdata)
	tobW.Magic = wire.MagicTOB
	tob := tobW.Frame(wire.Heartbeat{})
	ref := wiretest.NewFrameWriter(2, wire.PortRefdata).Frame(wire.Heartbeat{})
	if d.seen(wire.PortMktdata, mbo) || d.seen(wire.PortMktdata, tob) || d.seen(wire.PortRefdata, ref) {
		t.Fatal("a first frame was taken for a duplicate")
	}
	if !d.seen(wire.PortMktdata, mbo) || !d.seen(wire.PortMktdata, tob) || !d.seen(wire.PortRefdata, ref) {
		t.Fatal("a repeated frame was delivered twice")
	}
	if d.seen(wire.PortMktdata, []byte("junk")) {
		t.Fatal("an unparsable frame was dropped; Subscribe passes those through")
	}
}

// heartbeat is a channel 1 frame of the given port, session, Sequence Number and Send Timestamp.
func heartbeat(t *testing.T, port wire.Port, reset uint8, seq, sendTs uint64) []byte {
	t.Helper()
	f := wiretest.NewFrameWriter(1, port).Frame(wire.Heartbeat{})
	h, _, err := wire.ParseFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	h.ResetCount, h.Seq, h.SendTsNs = reset, seq, sendTs
	wiretest.PutFrameHeader(wire.MagicMBO, f, h)
	return f
}

// A reconnect's replay can start more than lateWindow behind what was delivered; those frames were sent
// earlier, so they stay dropped. A frame as far behind but sent later is a renumbered stream.
func TestDedupReplayBeyondLateWindow(t *testing.T) {
	frame := func(seq, sendTs uint64) []byte { return heartbeat(t, wire.PortMktdata, 0, seq, sendTs) }
	const hwm = 3 * lateWindow
	d := newDedup()
	if d.seen(wire.PortMktdata, frame(hwm, 1_000)) {
		t.Fatal("first frame dropped")
	}
	for _, seq := range []uint64{100, lateWindow, hwm - 1, hwm} { // the replay, sent before the mark
		if !d.seen(wire.PortMktdata, frame(seq, 500+seq%500)) {
			t.Fatalf("replayed seq %d delivered again", seq)
		}
	}
	if d.seen(wire.PortMktdata, frame(hwm+1, 1_001)) {
		t.Fatal("the next new frame was dropped")
	}
	if d.seen(wire.PortMktdata, frame(5, 2_000)) {
		t.Fatal("a renumbered stream, sent later, was dropped")
	}
	if !d.seen(wire.PortMktdata, frame(5, 2_000)) {
		t.Fatal("the renumbered stream's frame was delivered twice")
	}
}

// A reconnect's replay can reach back across a publisher restart, further than wire.StragglerWindow:
// the old session's frames, and the new one's already delivered, must not be delivered again.
func TestDedupReplayAcrossRestart(t *testing.T) {
	const ms = uint64(1e6)
	r1 := func(seq uint64) []byte { return heartbeat(t, wire.PortMktdata, 1, seq, 1e9+seq*ms) }
	r2 := func(seq uint64) []byte { return heartbeat(t, wire.PortMktdata, 2, seq, 5e9+seq*ms) }
	d := newDedup()
	for seq := range uint64(10) {
		if d.seen(wire.PortMktdata, r1(seq)) {
			t.Fatalf("session 1 seq %d dropped", seq)
		}
	}
	for seq := range uint64(5) {
		if d.seen(wire.PortMktdata, r2(seq)) {
			t.Fatalf("session 2 seq %d dropped", seq)
		}
	}
	// The replay after a reconnect: session 1's tail, one frame of it never delivered, then session 2.
	for seq := uint64(5); seq <= 10; seq++ {
		if !d.seen(wire.PortMktdata, r1(seq)) {
			t.Fatalf("replayed session 1 seq %d delivered after session 2 began", seq)
		}
	}
	for seq := range uint64(5) {
		if !d.seen(wire.PortMktdata, r2(seq)) {
			t.Fatalf("replayed session 2 seq %d delivered again", seq)
		}
	}
	if d.seen(wire.PortMktdata, r2(5)) {
		t.Fatal("session 2's next new frame was dropped")
	}
}

// A real restart is delivered from its first frame, even from a publisher whose clock runs behind, and
// a later session may reuse an earlier Reset Count.
func TestDedupNewSessionAfterRestart(t *testing.T) {
	d := newDedup()
	steps := []struct {
		reset  uint8
		seq    uint64
		sendTs uint64
	}{
		{1, 7, 1e9},
		{1, 8, 1e9 + 1},
		{2, 0, 5e9}, // restart
		{2, 1, 5e9 + 1},
		{3, 0, 3e9}, // restart, clock 2 s behind
		{3, 1, 3e9 + 1},
		{1, 0, 9e9}, // restart that reuses Reset Count 1
		{1, 1, 9e9 + 1},
	}
	for _, s := range steps {
		if d.seen(wire.PortMktdata, heartbeat(t, wire.PortMktdata, s.reset, s.seq, s.sendTs)) {
			t.Fatalf("session %d seq %d dropped", s.reset, s.seq)
		}
	}
}

const md, rd = wire.PortMktdata, wire.PortRefdata

// dedupStep is a frame fed to a dedup and whether it must be dropped.
type dedupStep struct {
	port        wire.Port
	reset       uint8
	seq, sendTs uint64
	drop        bool
}

func runSteps(t *testing.T, steps []dedupStep) {
	t.Helper()
	d := newDedup()
	for i, s := range steps {
		if got := d.seen(s.port, heartbeat(t, s.port, s.reset, s.seq, s.sendTs)); got != s.drop {
			t.Fatalf("step %d: %s session %d seq %d sendTs %d: dropped %v, want %v", i, s.port, s.reset, s.seq, s.sendTs, got, s.drop)
		}
	}
}

// After a restart onto a clock that runs behind, the left session's undelivered tail is later by the
// clock but must not switch back to it: the live session's frames would then be delivered again.
func TestDedupTailAfterClockBehindRestart(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 2, 0, 5e9, false},
		{md, 2, 1, 5e9 + 1, false},
		{md, 3, 0, 3e9, false}, // restart, clock 2 s behind
		{md, 3, 1, 3e9 + 1, false},
		{md, 2, 2, 5e9 + 2, true}, // session 2's tail, never delivered
		{md, 3, 0, 3e9, true},
		{md, 3, 1, 3e9 + 1, true},
		{md, 3, 2, 3e9 + 2, false},
	})
}

// A new session that reuses a Reset Count already left is delivered at once, even when its clock runs
// behind the current session's.
func TestDedupReusedResetClockBehind(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 1, 0, 5e9, false},
		{md, 1, 1, 5e9 + 1, false},
		{md, 2, 0, 9e9, false},
		{md, 2, 1, 9e9 + 1, false},
		{md, 1, 0, 7e9, false}, // restart reusing 1, clock 2 s behind session 2
		{md, 1, 1, 7e9 + 1, false},
		{md, 1, 1, 7e9 + 1, true},
	})
}

// A reconnect's replay across a clock-behind restart: what either session delivered, and the left
// session's undelivered tail, are dropped; the live session goes on.
func TestDedupReplayAcrossClockBehindRestart(t *testing.T) {
	var steps []dedupStep
	for seq := range uint64(5) {
		steps = append(steps, dedupStep{md, 2, seq, 5e9 + seq, false})
	}
	for seq := range uint64(3) {
		steps = append(steps, dedupStep{md, 3, seq, 3e9 + seq, false}) // restart, clock 2 s behind
	}
	for seq := uint64(2); seq <= 6; seq++ { // the replay: session 2 from seq 2, two frames never delivered
		steps = append(steps, dedupStep{md, 2, seq, 5e9 + seq, true})
	}
	for seq := range uint64(3) {
		steps = append(steps, dedupStep{md, 3, seq, 3e9 + seq, true})
	}
	runSteps(t, append(steps, dedupStep{md, 3, 3, 3e9 + 3, false}))
}

// Frames of a session never delivered from, sent long before the current one began, are taken for a
// restart onto a clock that runs behind. If the left session then goes on, it is resumed without
// delivering anything twice, losing at most wire.StragglerWindow.
func TestDedupResumesLeftSession(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 2, 100, 5e9, false},
		{md, 2, 101, 5e9 + 1, false},
		{md, 1, 50, 2e9, false}, // an older session, first seen now
		{md, 2, 101, 5e9 + 1, true},
		{md, 2, 102, 5e9 + 2, true},
		{md, 2, 103, 5e9 + 2 + wire.StragglerWindow, false},
		{md, 2, 104, 5e9 + 3 + wire.StragglerWindow, false},
		{md, 1, 51, 2e9 + 1, true},
	})
}

// A left session's tail on a port it never delivered on, sent after its last frame on another port, is
// still its tail; ports' marks and timestamps are not compared with each other.
func TestDedupTailOnAnotherPort(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 2, 0, 5e9, false},
		{md, 2, 1, 5e9 + 1, false},
		{md, 3, 0, 3e9, false}, // restart, clock 2 s behind
		{rd, 2, 0, 5e9 + 2, true},
		{md, 3, 0, 3e9, true},
		{md, 3, 1, 3e9 + 1, false},
		{rd, 3, 0, 3e9 + 2, false},
	})
}

// A new session reusing a left Reset Count is recognized on any port that session delivered on.
func TestDedupReusedResetOnAnotherPort(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 1, 5, 1e9, false},
		{rd, 1, 2, 1e9 + 1, false},
		{md, 2, 0, 5e9, false},
		{rd, 1, 0, 9e9, false}, // restart reusing 1
		{md, 1, 0, 9e9 + 1, false},
		{md, 2, 1, 5e9 + 1, true},
	})
}

// A reused Reset Count first seen on a port its earlier session never used resumes that session's
// marks; a frame at or below one of them but sent well after it is the new session, renumbered.
func TestDedupReusedResetOnUnmarkedPort(t *testing.T) {
	const sn = wire.PortSnapshot
	runSteps(t, []dedupStep{
		{md, 1, 5, 1e9, false},
		{md, 2, 0, 5e9, false},
		{sn, 1, 0, 9e9, false}, // restart reusing 1
		{md, 1, 0, 9e9 + 1, false},
		{md, 1, 0, 9e9 + 1, true},
		{md, 1, 1, 9e9 + 2, false},
	})
}

// Below its port's mark, a frame sent up to wire.StragglerWindow later is still dropped: a publisher
// clock stepping back must not let a replay through.
func TestDedupClockStepBack(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 1, 10, 2e9, false},
		{md, 1, 11, 1.5e9, false}, // clock stepped back 0.5 s
		{md, 1, 10, 2e9, true},    // replayed
		{md, 1, 12, 1.5e9 + 1, false},
	})
}

// A left session's undelivered tail, however long, is sent before the current session's newest frame,
// so it never resumes the left session.
func TestDedupLongTailStaysDropped(t *testing.T) {
	t.Run("past the window", func(t *testing.T) {
		runSteps(t, []dedupStep{
			{md, 1, 10, 1e9, false},
			{md, 2, 0, 9e9, false},
			{md, 2, 1, 9e9 + 1, false},
			{md, 1, 11, 1.5e9, true},
			{md, 1, 12, 3e9, true},
			{md, 2, 2, 9e9 + 2, false},
		})
	})
	t.Run("one frame", func(t *testing.T) {
		runSteps(t, []dedupStep{
			{md, 1, 0, 1e9, false},
			{md, 1, 1, 1e9 + 1, false},
			{md, 2, 0, 9e9, false},
			{md, 2, 1, 9e9 + 1, false},
			{md, 1, 2, 4e9, true},
			{md, 2, 2, 9e9 + 2, false},
		})
	})
}

// A new session reusing a Reset Count keeps what the earlier one delivered on other ports, so a replay
// of it there stays dropped, while the new session's first frame there is still delivered.
func TestDedupReusedResetKeepsOtherPorts(t *testing.T) {
	runSteps(t, []dedupStep{
		{md, 1, 100, 1e9, false},
		{rd, 1, 50, 1e9, false},
		{md, 2, 0, 5e9, false},
		{md, 1, 0, 9e9, false}, // restart reusing 1
		{rd, 1, 49, 1e9 - 10, true},
		{rd, 1, 0, 9e9 + 1, false},
		{rd, 1, 0, 9e9 + 1, true},
	})
}
