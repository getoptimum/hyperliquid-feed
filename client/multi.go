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
// hl-mbo-xyz only), so a frame of the same magic, channel and port at or below the Sequence Number
// already delivered by any feed is dropped and counted in that feed's Stats.Duplicates. A feed
// with a negative ReorderWait is not deduplicated.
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

type lastSeq struct {
	stream streamKey
	port   wire.Port
}

// dedup keeps a high-water mark per stream and port, which keeps the merged frames in Sequence
// Number order as each feed's own reorderer does.
type dedup struct {
	streams map[streamKey]*stream
	last    map[lastSeq]mark
}

// stream is a stream's current session and, per Reset Count it replaced, the last Send Timestamp delivered.
type stream struct {
	reset  uint8
	sendTs uint64 // Send Timestamp of the first frame seen from the current session
	lastTs uint64 // latest Send Timestamp delivered from the current session
	ended  map[uint8]uint64
}

// replayed reports whether h belongs to a session this stream already left: a replay reaching back
// across a restart, delivered or superseded. A new session reusing that Reset Count is sent later.
func (s *stream) replayed(h wire.FrameHeader) bool {
	ts, ok := s.ended[h.ResetCount]
	return ok && (h.SendTsNs <= ts || h.SendTsNs < s.sendTs)
}

type mark struct {
	seq    uint64
	sendTs uint64
}

func newDedup() *dedup {
	return &dedup{streams: map[streamKey]*stream{}, last: map[lastSeq]mark{}}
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
		s = &stream{reset: h.ResetCount, sendTs: h.SendTsNs, ended: map[uint8]uint64{}}
		d.streams[sk] = s
	case s.reset == h.ResetCount:
	case wire.Straggler(h, s.reset, s.sendTs), s.replayed(h):
		return true
	default:
		s.ended[s.reset] = max(s.ended[s.reset], s.lastTs)
		s.reset, s.sendTs, s.lastTs = h.ResetCount, h.SendTsNs, 0
		for p := range wire.Port(wire.NumPorts) {
			delete(d.last, lastSeq{sk, p})
		}
	}
	// Far behind is a renumbered stream only if it was sent later; a replay's overlap was sent earlier.
	k := lastSeq{sk, port}
	if last, ok := d.last[k]; ok && h.Seq <= last.seq && (last.seq-h.Seq <= lateWindow || h.SendTsNs <= last.sendTs) {
		return true
	}
	d.last[k] = mark{h.Seq, h.SendTsNs}
	s.lastTs = max(s.lastTs, h.SendTsNs)
	return false
}
