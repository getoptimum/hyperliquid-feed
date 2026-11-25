// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire_test

import (
	"errors"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

// decodeAll walks a frame body and decodes every known message.
func decodeAll(t *testing.T, body []byte) (out []wire.Message, flags []uint16) {
	t.Helper()
	for len(body) > 0 {
		typ, msg, rest, err := wire.NextMessage(body)
		if err != nil {
			t.Fatal(err)
		}
		body = rest
		if typ == 0 {
			break
		}
		m, err := wire.Decode(msg)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
		flags = append(flags, wire.MessageFlags(msg))
	}
	return out, flags
}

func TestFrameRoundTrip(t *testing.T) {
	w := wiretest.NewFrameWriter(2, wire.PortMktdata)
	w.ResetCount = 5
	msgs := []wire.Message{
		wire.OrderAdd{InstrumentID: 1, PerInstrumentSeq: 1, OrderID: 10, Price: 100, Quantity: 3},
		wire.OrderExecute{InstrumentID: 1, PerInstrumentSeq: 2, OrderID: 10, ExecQuantity: 1},
		wire.Trade{InstrumentID: 1, TradeID: 99},
		wire.BatchBoundary{BatchID: 7, BatchTime: 8},
	}
	f := w.Frame(msgs...)
	h, body, err := wire.ParseFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	want := wire.FrameHeader{ChannelID: 2, MsgCount: 4, ResetCount: 5, FrameLen: uint16(len(f))}
	if h != want {
		t.Fatalf("header %+v want %+v", h, want)
	}
	got, flags := decodeAll(t, body)
	if len(got) != len(msgs) {
		t.Fatalf("got %d messages", len(got))
	}
	for i := range msgs {
		if got[i] != msgs[i] || flags[i] != 0 {
			t.Errorf("%d: %+v flags %x, want %+v", i, got[i], flags[i], msgs[i])
		}
	}
}

func TestSnapshotFramesCarryFlag(t *testing.T) {
	w := wiretest.NewFrameWriter(1, wire.PortSnapshot)
	var frames [][]byte
	const n = 100
	for i := range n {
		frames = append(frames, w.Add(wire.SnapshotOrder{SnapshotID: 1, OrderID: uint64(i)})...)
	}
	frames = append(frames, w.Flush()...)
	if per := (wire.MaxFrameLen - wire.FrameHeaderLen) / wire.LenSnapshotOrder; len(frames) != (n+per-1)/per {
		t.Fatalf("frames %d", len(frames))
	}
	total := 0
	for i, f := range frames {
		h, body, err := wire.ParseFrame(f)
		if err != nil || h.Seq != uint64(i) {
			t.Fatalf("frame %d: seq %d, %v", i, h.Seq, err)
		}
		msgs, flags := decodeAll(t, body)
		for j, m := range msgs {
			if flags[j]&wire.FlagSnapshot == 0 || m.(wire.SnapshotOrder).OrderID != uint64(total) {
				t.Fatalf("message %d: %+v flags %x", total, m, flags[j])
			}
			total++
		}
	}
	if total != n {
		t.Fatalf("total %d", total)
	}
}

func TestParseFrameErrors(t *testing.T) {
	good := frameOf(wire.PortMktdata, wire.Heartbeat{})
	mut := func(f func([]byte) []byte) []byte { return f(append([]byte{}, good...)) }
	cases := []struct {
		name string
		b    []byte
		want error
	}{
		{"short", good[:10], wire.ErrShortFrame},
		{"magic", mut(func(b []byte) []byte { b[0] = 0x5A; return b }), wire.ErrBadMagic},
		{"schema2", mut(func(b []byte) []byte { b[2] = 2; return b }), wire.ErrSchemaVersion},
		{"len", mut(func(b []byte) []byte { b[22]++; return b }), wire.ErrFrameLength},
		{"trailing", append(append([]byte{}, good...), 0), wire.ErrFrameLength},
	}
	for _, c := range cases {
		if _, _, err := wire.ParseFrame(c.b); !errors.Is(err, c.want) {
			t.Errorf("%s: %v want %v", c.name, err, c.want)
		}
	}
	big := make([]byte, wire.MaxFrameLen+1)
	wiretest.PutFrameHeader(wire.MagicMBO, big, wire.FrameHeader{FrameLen: uint16(len(big))})
	if _, _, err := wire.ParseFrame(big); !errors.Is(err, wire.ErrFrameTooLong) {
		t.Errorf("too long: %v", err)
	}
}

func TestTOBFrame(t *testing.T) {
	w := wiretest.NewFrameWriter(1, wire.PortMktdata)
	w.Magic, w.ResetCount = wire.MagicTOB, 9
	q := wire.Quote{InstrumentID: 3, SourceID: 1, UpdateFlags: wire.QuoteBidUpdated | wire.QuoteAskGone, BidPrice: 5, BidQuantity: 6, BidSourceCount: 2}
	f := w.Frame(q)
	if f[0] != 0x5A || f[1] != 0x44 {
		t.Fatalf("magic bytes %x", f[:2])
	}
	if _, _, err := wire.ParseFrame(f); !errors.Is(err, wire.ErrBadMagic) {
		t.Fatalf("MBO parser took a TOB frame: %v", err)
	}
	h, body, err := wire.ParseFrameAs(wire.MagicTOB, f)
	want := wire.FrameHeader{ChannelID: 1, MsgCount: 1, ResetCount: 9, FrameLen: uint16(len(f))}
	if err != nil || h != want {
		t.Fatalf("%+v %v", h, err)
	}
	if got, _ := decodeAll(t, body); len(got) != 1 || got[0] != q {
		t.Fatalf("%+v", got)
	}
}

func TestNextMessageSkipsUnknown(t *testing.T) {
	body := []byte{0x05, 6, 0, 0, 0xAA, 0xBB} // reserved type, skipped by length
	body = wiretest.Append(body, wire.Heartbeat{ChannelID: 4})
	body = append(body, 0x7E, 4, 0, 0) // trailing unknown
	typ, msg, rest, err := wire.NextMessage(body)
	if err != nil || typ != wire.TypeHeartbeat || len(msg) != wire.LenHeartbeat {
		t.Fatalf("%x %d %v", typ, len(msg), err)
	}
	typ, msg, rest, err = wire.NextMessage(rest)
	if err != nil || typ != 0 || msg != nil || len(rest) != 0 {
		t.Fatalf("tail: %x %v %d %v", typ, msg, len(rest), err)
	}
	for _, bad := range [][]byte{{0x10}, {0x10, 2, 0, 0}, {0x10, 52, 0, 0}} {
		if _, _, _, err := wire.NextMessage(bad); err == nil {
			t.Errorf("%x accepted", bad)
		}
	}
}

func TestStraggler(t *testing.T) {
	const cur = uint64(10e9)
	for _, c := range []struct {
		reset uint8
		ts    uint64
		want  bool
	}{
		{5, cur - 1, true},                         // just before the session began
		{6, cur - 1, false},                        // same session
		{5, cur + 1, false},                        // sent after: a new session
		{5, cur - wire.StragglerWindow - 1, false}, // far behind: a publisher clock running slow
	} {
		if got := wire.Straggler(wire.FrameHeader{ResetCount: c.reset, SendTsNs: c.ts}, 6, cur); got != c.want {
			t.Errorf("reset %d ts %d: %v, want %v", c.reset, c.ts, got, c.want)
		}
	}
}
