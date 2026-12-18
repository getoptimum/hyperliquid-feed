package client

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

// FeedError names the feed whose error ended [SubscribeAll].
type FeedError struct {
	URL string
	Err error
}

func (e *FeedError) Error() string { return e.URL + ": " + e.Err.Error() }

func (e *FeedError) Unwrap() error { return e.Err }

// SubscribeAll runs [Subscribe] for each of feeds at once, typically the same key on several feeds
// of one metro. Calls to the feeds' OnFrame never overlap, so they may share state without locks.
//
// Two feeds can carry the same channel (hl-mbo carries trade.xyz, channel 2, until it moves to
// hl-mbo-xyz only), so a frame of the same magic, channel, Reset Count and port at or below the
// Sequence Number already delivered by any feed is dropped and counted in that feed's
// Stats.Duplicates, as is the undelivered tail of a session the stream has left (exact unless a
// publisher clock runs more than wire.StragglerWindow behind another). A feed with a negative
// ReorderWait is not deduplicated.
//
// When one feed's Subscribe returns, SubscribeAll stops the others and returns once all have
// returned: ctx.Err() if ctx ended, otherwise the first feed's error as a *[FeedError].
func SubscribeAll(ctx context.Context, feeds ...Options) error {
	if len(feeds) == 0 {
		return errors.New("client: SubscribeAll needs at least one feed")
	}
	for _, o := range feeds {
		if o.OnFrame == nil {
			return errors.New("client: OnFrame is required")
		}
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	d := newDedup()
	errs := make(chan error, len(feeds))
	var wg sync.WaitGroup
	for _, o := range feeds {
		onFrame, dedupe := o.OnFrame, o.ReorderWait >= 0
		if o.Stats == nil {
			o.Stats = &Stats{}
		}
		st := o.Stats
		o.OnFrame = func(port wire.Port, frame []byte) error {
			mu.Lock()
			defer mu.Unlock()
			if dedupe && d.seen(port, frame) {
				st.Duplicates.Add(1)
				return nil
			}
			return onFrame(port, frame)
		}
		wg.Go(func() {
			errs <- &FeedError{URL: o.URL, Err: Subscribe(sctx, o)}
			cancel()
		})
	}
	wg.Wait()
	close(errs)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// The feed that failed first sends before it cancels the rest, so its error comes first.
	return <-errs
}

type streamKey struct {
	magic uint16
	ch    uint8
}

// dedup keeps a high-water mark per stream, session and port, which keeps the merged frames in
// Sequence Number order as each feed's own reorderer does. Marks outlive their session, so a replay
// reaching back across a restart finds what it already delivered from either side.
type dedup struct {
	streams map[streamKey]*stream
}

type stream struct {
	reset  uint8
	sendTs uint64                   // Send Timestamp of the first frame seen from the current session
	marks  [256][wire.NumPorts]mark // per Reset Count and port, the last frame delivered
}

type mark struct {
	seq, sendTs uint64
	ok          bool
}

// renumbered reports whether h, at or below the mark on its port, was sent well after it: a replay was
// sent no later than the mark, so h is a new session's. The margin keeps a publisher clock stepping back
// from letting a replay through.
func (m mark) renumbered(h wire.FrameHeader) bool {
	return m.ok && h.Seq <= m.seq && h.SendTsNs > m.sendTs+wire.StragglerWindow
}

// lastTs is the latest Send Timestamp delivered from a session, and whether any was.
func (s *stream) lastTs(reset uint8) (ts uint64, ok bool) {
	for _, m := range s.marks[reset] {
		if m.ok {
			ts, ok = max(ts, m.sendTs), true
		}
	}
	return ts, ok
}

func newDedup() *dedup {
	return &dedup{streams: map[streamKey]*stream{}}
}

func (d *dedup) seen(port wire.Port, frame []byte) bool {
	h, ok := header(frame)
	if !ok {
		return false
	}
	sk := streamKey{binary.LittleEndian.Uint16(frame), h.ChannelID}
	s := d.streams[sk]
	switch {
	case s == nil:
		s = &stream{reset: h.ResetCount, sendTs: h.SendTsNs}
		d.streams[sk] = s
	case s.reset == h.ResetCount:
	case wire.Straggler(h, s.reset, s.sendTs):
		return true
	default:
		if ts, left := s.lastTs(h.ResetCount); left {
			// Returning to a session already left takes evidence that it is live: a new session reusing
			// its Reset Count, renumbered on this port, or one sent well after the newest frame of both.
			// Its marks stay, so a replay of it on another port stays dropped.
			cur, _ := s.lastTs(s.reset)
			m := s.marks[h.ResetCount][port]
			switch {
			case m.renumbered(h):
			case m.ok && h.Seq <= m.seq:
				return true
			case h.SendTsNs <= max(ts, cur)+wire.StragglerWindow:
				return true // the left session's undelivered tail
			}
		}
		s.reset, s.sendTs = h.ResetCount, h.SendTsNs
	}
	// Far behind is a renumbered stream if it was sent later at all; a replay's overlap was sent earlier.
	m := &s.marks[h.ResetCount][port]
	if m.ok && h.Seq <= m.seq && !m.renumbered(h) && (m.seq-h.Seq <= lateWindow || h.SendTsNs <= m.sendTs) {
		return true
	}
	*m = mark{h.Seq, h.SendTsNs, true}
	return false
}
