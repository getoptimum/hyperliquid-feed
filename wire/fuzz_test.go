// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire_test

import (
	"bytes"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

func FuzzParseFrame(f *testing.F) {
	for _, v := range handVectors() {
		f.Add(frameOf(wire.PortMktdata, v.msg))
	}
	f.Add(frameOf(wire.PortSnapshot, wire.SnapshotBegin{}, wire.SnapshotOrder{}, wire.SnapshotEnd{}))
	f.Fuzz(func(t *testing.T, b []byte) {
		h, body, err := wire.ParseFrame(b)
		if err != nil {
			return
		}
		if int(h.FrameLen) != len(b) || len(body) != len(b)-wire.FrameHeaderLen {
			t.Fatalf("accepted inconsistent frame %+v len %d", h, len(b))
		}
		for len(body) > 0 {
			typ, msg, rest, err := wire.NextMessage(body)
			if err != nil {
				return
			}
			if len(rest) >= len(body) {
				t.Fatal("NextMessage made no progress")
			}
			body = rest
			if typ == 0 {
				continue
			}
			m, err := wire.Decode(msg)
			if err != nil {
				continue
			}
			// Re-encoding a decoded message and decoding again is the identity.
			again, err := wire.Decode(wiretest.Append(nil, m))
			if err != nil || again != m {
				t.Fatalf("re-encode of %T: %v", m, err)
			}
		}
	})
}

func FuzzSplitContainer(f *testing.F) {
	fr := frameOf(wire.PortMktdata, wire.Heartbeat{})
	f.Add(wiretest.AppendContainer(wiretest.AppendContainer(nil, wire.PortMktdata, fr), wire.PortSnapshot, fr))
	f.Add([]byte{0, 24, 0})
	f.Fuzz(func(t *testing.T, msg []byte) {
		var rebuilt []byte
		err := wire.SplitContainer(msg, func(p wire.Port, frame []byte) error {
			rebuilt = wiretest.AppendContainer(rebuilt, p, frame)
			return nil
		})
		if err != nil {
			if rebuilt != nil {
				t.Fatal("frames delivered from a rejected message")
			}
			return
		}
		if !bytes.Equal(rebuilt, msg) {
			t.Fatalf("container did not round-trip:\n%x\n%x", rebuilt, msg)
		}
	})
}
