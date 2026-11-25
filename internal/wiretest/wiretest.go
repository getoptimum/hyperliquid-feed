// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, encoders kept for tests only, reworded.

// Package wiretest encodes frames and containers for tests. The public wire package only decodes.
package wiretest

import (
	"encoding/binary"
	"unicode/utf8"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

var le = binary.LittleEndian

// PutFrameHeader writes h into b[:wire.FrameHeaderLen], opening with magic.
func PutFrameHeader(magic uint16, b []byte, h wire.FrameHeader) {
	le.PutUint16(b[0:], magic)
	b[2] = wire.SchemaVersion
	b[3] = h.ChannelID
	le.PutUint64(b[4:], h.Seq)
	le.PutUint64(b[12:], h.SendTsNs)
	b[20] = h.MsgCount
	b[21] = h.ResetCount
	le.PutUint16(b[22:], h.FrameLen)
}

// AppendContainer appends one container entry carrying frame for port to dst.
func AppendContainer(dst []byte, port wire.Port, frame []byte) []byte {
	if len(frame) < wire.FrameHeaderLen || len(frame) > wire.MaxFrameLen || !port.Valid() {
		panic("wiretest: AppendContainer: frame length or port out of range")
	}
	dst = append(dst, byte(port), byte(len(frame)), byte(len(frame)>>8))
	return append(dst, frame...)
}

// Symbol returns s as a NUL-padded char[64] field.
func Symbol(s string) (b [64]byte) { setText(b[:], s); return b }

// Leg returns s as a NUL-padded char[8] field.
func Leg(s string) (b [8]byte) { setText(b[:], s); return b }

// setText writes s into dst truncated at a UTF-8 code point boundary, cut at any NUL, and NUL-padded.
func setText(dst []byte, s string) {
	n := min(len(s), len(dst))
	for i := range n {
		if s[i] == 0 {
			n = i
			break
		}
	}
	for n < len(s) && n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	copy(dst, s[:n])
	clear(dst[n:])
}

// FrameWriter packs messages into frames for one (channel, port) and owns that port's Sequence
// Number, which starts at 0. It sets FlagSnapshot on messages written to the snapshot port.
type FrameWriter struct {
	Magic      uint16
	Channel    uint8
	Port       wire.Port
	ResetCount uint8
	seq        uint64
	buf        []byte
	count      int
}

// NewFrameWriter returns an MBO FrameWriter.
func NewFrameWriter(channel uint8, port wire.Port) *FrameWriter {
	return &FrameWriter{Magic: wire.MagicMBO, Channel: channel, Port: port}
}

// Add appends m to the frame in progress, first emitting that frame if m does not fit.
func (w *FrameWriter) Add(m wire.Message) (flushed [][]byte) {
	if w.count > 0 && (len(w.buf)+wire.MessageLen(m.Type()) > wire.MaxFrameLen || w.count == wire.MaxMsgCount) {
		flushed = append(flushed, w.emit())
	}
	if w.buf == nil {
		w.buf = make([]byte, wire.FrameHeaderLen, wire.MaxFrameLen)
	}
	off := len(w.buf)
	w.buf = Append(w.buf, m)
	if w.Port == wire.PortSnapshot {
		le.PutUint16(w.buf[off+2:], wire.FlagSnapshot)
	}
	w.count++
	return flushed
}

// Flush emits the frame in progress, if any.
func (w *FrameWriter) Flush() [][]byte {
	if w.count == 0 {
		return nil
	}
	return [][]byte{w.emit()}
}

// Frame adds msgs and returns them as one frame.
func (w *FrameWriter) Frame(msgs ...wire.Message) []byte {
	for _, m := range msgs {
		if w.Add(m) != nil {
			panic("wiretest: messages do not fit one frame")
		}
	}
	return w.emit()
}

// NextSeq is the Sequence Number the next emitted frame will carry.
func (w *FrameWriter) NextSeq() uint64 { return w.seq }

// Reset discards the frame in progress, adopts a new Reset Count and restarts Sequence Numbers at 0.
func (w *FrameWriter) Reset(resetCount uint8) {
	w.ResetCount, w.seq, w.buf, w.count = resetCount, 0, nil, 0
}

func (w *FrameWriter) emit() []byte {
	if w.buf == nil {
		w.buf = make([]byte, wire.FrameHeaderLen, wire.MaxFrameLen)
	}
	f := w.buf
	PutFrameHeader(w.Magic, f, wire.FrameHeader{
		ChannelID:  w.Channel,
		Seq:        w.seq,
		MsgCount:   uint8(w.count),
		ResetCount: w.ResetCount,
		FrameLen:   uint16(len(f)),
	})
	w.seq++
	w.buf, w.count = nil, 0
	return f
}
