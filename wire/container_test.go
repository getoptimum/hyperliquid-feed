// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

func frameOf(port wire.Port, msgs ...wire.Message) []byte {
	return wiretest.NewFrameWriter(1, port).Frame(msgs...)
}

func TestSplitContainer(t *testing.T) {
	f1 := frameOf(wire.PortMktdata, wire.OrderAdd{OrderID: 1}, wire.BatchBoundary{BatchID: 9})
	f2 := frameOf(wire.PortRefdata, wire.ManifestSummary{ChannelID: 1})
	f3 := frameOf(wire.PortSnapshot, wire.SnapshotEnd{InstrumentID: 3})
	msg := wiretest.AppendContainer(nil, wire.PortMktdata, f1)
	msg = wiretest.AppendContainer(msg, wire.PortRefdata, f2)
	msg = wiretest.AppendContainer(msg, wire.PortSnapshot, f3)
	var ports []wire.Port
	var frames [][]byte
	err := wire.SplitContainer(msg, func(p wire.Port, f []byte) error {
		ports = append(ports, p)
		frames = append(frames, f)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{f1, f2, f3}
	if len(frames) != len(want) {
		t.Fatalf("got %d frames", len(frames))
	}
	for i := range want {
		if ports[i] != wire.Port(i) || !bytes.Equal(frames[i], want[i]) {
			t.Fatalf("entry %d: port %d", i, ports[i])
		}
	}
}

func TestSplitContainerRejectsWholeMessage(t *testing.T) {
	good := wiretest.AppendContainer(nil, wire.PortMktdata, frameOf(wire.PortMktdata, wire.Heartbeat{}))
	cases := map[string][]byte{
		"empty":         {},
		"overrun":       append(append([]byte{}, good...), good[:len(good)-1]...),
		"short header":  append(append([]byte{}, good...), 0, 1),
		"bad port":      append(append([]byte{}, good...), append([]byte{3}, good[1:]...)...),
		"length < 24":   append(append([]byte{}, good...), 0, 23, 0),
		"length > 1232": append(append([]byte{}, good...), 0, 0xD1, 0x04),
	}
	for name, msg := range cases {
		called := 0
		err := wire.SplitContainer(msg, func(wire.Port, []byte) error { called++; return nil })
		if !errors.Is(err, wire.ErrContainer) || called != 0 {
			t.Errorf("%s: err %v, delivered %d", name, err, called)
		}
	}
}

func TestSplitContainerStopsOnCallbackError(t *testing.T) {
	f := frameOf(wire.PortMktdata, wire.Heartbeat{})
	msg := wiretest.AppendContainer(wiretest.AppendContainer(nil, wire.PortMktdata, f), wire.PortMktdata, f)
	stop := errors.New("stop")
	n := 0
	if err := wire.SplitContainer(msg, func(wire.Port, []byte) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
		t.Fatalf("%v %d", err, n)
	}
}
