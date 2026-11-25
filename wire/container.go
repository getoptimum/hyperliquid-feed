// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire

// ContainerEntryHeaderLen is the per-frame overhead of a container: u8 port, u16 length.
const ContainerEntryHeaderLen = 3

// SplitContainer calls fn for each frame in a container message, in order. The whole message is
// validated before fn is first called, so a malformed message (empty, unknown port, a length outside
// FrameHeaderLen..MaxFrameLen, or a length running past the end) delivers nothing and returns
// [ErrContainer]. An error from fn stops the walk and is returned. frame aliases msg.
func SplitContainer(msg []byte, fn func(port Port, frame []byte) error) error {
	if len(msg) == 0 {
		return ErrContainer
	}
	for b := msg; len(b) > 0; {
		if len(b) < ContainerEntryHeaderLen || !Port(b[0]).Valid() {
			return ErrContainer
		}
		n := int(le.Uint16(b[1:]))
		if n < FrameHeaderLen || n > MaxFrameLen || n > len(b)-ContainerEntryHeaderLen {
			return ErrContainer
		}
		b = b[ContainerEntryHeaderLen+n:]
	}
	for b := msg; len(b) > 0; {
		n := int(le.Uint16(b[1:]))
		if err := fn(Port(b[0]), b[ContainerEntryHeaderLen:ContainerEntryHeaderLen+n]); err != nil {
			return err
		}
		b = b[ContainerEntryHeaderLen+n:]
	}
	return nil
}
