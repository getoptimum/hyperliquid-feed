// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

// Package wire decodes the Hyperliquid market-by-order (MBO) and top-of-book (TOB) feeds.
//
// Each websocket message is a container of frames ([SplitContainer]). A frame is a 24-byte
// [FrameHeader] followed by up to 255 messages, each opening with a 4-byte header (type, length,
// flags). [ParseFrame] validates a frame and returns its body, [NextMessage] walks the body and skips
// unknown types, and the Decode* functions read one message. Everything is little-endian and
// fixed-size; decoders do not allocate and accept messages longer than their layout, since later
// revisions may append fields. docs/wire-format.md describes the format in full.
package wire
