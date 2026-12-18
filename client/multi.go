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
	reset  uint8
	port   wire.Port
}

// dedup keeps a high-water mark per stream, session and port, which keeps the merged frames in
// Sequence Number order as each feed's own reorderer does. Marks outlive their session, so a replay
// reaching back across a restart finds what it already delivered from either side.
type dedup struct {
	streams map[streamKey]*stream
	last    map[lastSeq]mark
}

type stream struct {
	reset  uint8
	sendTs uint64           // Send Timestamp of the first frame seen from the current session
	lastTs map[uint8]uint64 // per Reset Count delivered from, its latest Send Timestamp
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
	k := lastSeq{sk, h.ResetCount, port}
	s := d.streams[sk]
	switch {
	case s == nil:
		s = &stream{lastTs: map[uint8]uint64{}}
		d.streams[sk] = s
		s.reset, s.sendTs = h.ResetCount, h.SendTsNs
	case s.reset == h.ResetCount:
	case wire.Straggler(h, s.reset, s.sendTs):
		return true
	default:
		if ts, left := s.lastTs[h.ResetCount]; left {
			// Returning to a session already left takes evidence it is live: clocks of two sessions may
			// disagree, so only the left session's own marks and timestamps are compared.
			m, ok := d.last[k]
			switch {
			case ok && h.Seq <= m.seq && h.SendTsNs <= m.sendTs:
				return true
			case (!ok || h.Seq <= m.seq) && h.SendTsNs > ts:
				// Renumbered and sent later: a new session reusing the Reset Count.
				for p := range wire.Port(wire.NumPorts) {
					delete(d.last, lastSeq{sk, h.ResetCount, p})
				}
			case h.SendTsNs > ts+wire.StragglerWindow:
				// The left session kept sending, so leaving it was wrong; its marks still hold.
			default:
				return true // the left session's undelivered tail
			}
		}
		s.reset, s.sendTs = h.ResetCount, h.SendTsNs
	}
	// Far behind is a renumbered stream only if it was sent later; a replay's overlap was sent earlier.
	if last, ok := d.last[k]; ok && h.Seq <= last.seq && (last.seq-h.Seq <= lateWindow || h.SendTsNs <= last.sendTs) {
		return true
	}
	d.last[k] = mark{h.Seq, h.SendTsNs}
	s.lastTs[h.ResetCount] = max(s.lastTs[h.ResetCount], h.SendTsNs)
	return false
}
