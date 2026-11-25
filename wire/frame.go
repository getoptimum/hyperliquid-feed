// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire

// FrameHeader is the 24-byte header that opens every frame. Magic and Schema Version are implied:
// the parser rejects anything but the expected pair.
type FrameHeader struct {
	ChannelID  uint8
	Seq        uint64
	SendTsNs   uint64
	MsgCount   uint8
	ResetCount uint8
	FrameLen   uint16
}

// StragglerWindow bounds how long before a session's first frame a straggler can have been sent.
// It also caps what a publisher whose clock runs behind can lose: a new session sent further back
// than this is taken as new at once.
const StragglerWindow = uint64(1e9)

// Straggler reports whether h, of a Reset Count other than the current session's, was sent shortly
// before sessionTs, the Send Timestamp of the first frame seen from that session: a late frame of an
// earlier session rather than the start of a new one.
func Straggler(h FrameHeader, reset uint8, sessionTs uint64) bool {
	return h.ResetCount != reset && h.SendTsNs < sessionTs && sessionTs-h.SendTsNs <= StragglerWindow
}

// ParseFrame validates an MBO frame and returns its header and the message body that follows it.
func ParseFrame(b []byte) (FrameHeader, []byte, error) { return ParseFrameAs(MagicMBO, b) }

// ParseFrameAs validates a frame that must open with magic ([MagicMBO] or [MagicTOB]) and returns
// its header and body. The Frame Length must equal len(b).
func ParseFrameAs(magic uint16, b []byte) (FrameHeader, []byte, error) {
	if len(b) < FrameHeaderLen {
		return FrameHeader{}, nil, ErrShortFrame
	}
	if le.Uint16(b[0:]) != magic {
		return FrameHeader{}, nil, ErrBadMagic
	}
	if b[2] != SchemaVersion {
		return FrameHeader{}, nil, ErrSchemaVersion
	}
	h := FrameHeader{
		ChannelID:  b[3],
		Seq:        le.Uint64(b[4:]),
		SendTsNs:   le.Uint64(b[12:]),
		MsgCount:   b[20],
		ResetCount: b[21],
		FrameLen:   le.Uint16(b[22:]),
	}
	if int(h.FrameLen) != len(b) {
		return h, nil, ErrFrameLength
	}
	if len(b) > MaxFrameLen {
		return h, nil, ErrFrameTooLong
	}
	return h, b[FrameHeaderLen:], nil
}

// NextMessage returns the next message of a known type in body and the bytes after it. Messages of
// unknown types are skipped by their Message Length. When body holds no further known message it
// returns typ 0, a nil msg and an empty rest, so a loop over `len(body) > 0` terminates.
func NextMessage(body []byte) (typ uint8, msg, rest []byte, err error) {
	for len(body) > 0 {
		if len(body) < MsgHeaderLen {
			return 0, nil, nil, ErrMessageTruncated
		}
		n := int(body[1])
		if n < MsgHeaderLen {
			return 0, nil, nil, ErrMessageLength
		}
		if n > len(body) {
			return 0, nil, nil, ErrMessageTruncated
		}
		typ, msg, body = body[0], body[:n], body[n:]
		if MessageLen(typ) != 0 {
			return typ, msg, body, nil
		}
	}
	return 0, nil, body, nil
}
