package client

import (
	"errors"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

const (
	// maxHeld bounds the frames held per (channel, port); past it the oldest gap is given up early.
	maxHeld = 4096
	// lateWindow: a frame further behind than this is a renumbered stream, not a straggler.
	lateWindow = 1 << 16
	// retiredFor: frames of a replaced Reset Count are stragglers this long; after it, that Reset
	// Count returning is a new session.
	retiredFor = time.Second
)

// reorderer restores Sequence Number order per (channel, port). A relay forwards whichever copy of a
// message reaches it first over several paths, so a message can overtake the one before it.
type reorderer struct {
	wait    time.Duration
	emit    func(wire.Port, []byte) error
	late    *atomic.Uint64
	now     func() time.Time
	resets  map[uint8]uint8        // Reset Count per channel
	retired map[[2]uint8]time.Time // (channel, Reset Count) replaced, and when
	lines   map[lineKey]*line
	fresh   map[uint8]bool // channels whose session began here, so every line starts at 0
}

type lineKey struct {
	ch   uint8
	port wire.Port
}

type line struct {
	port  wire.Port
	next  uint64
	held  map[uint64][]byte
	since time.Time // when the current gap opened
}

func newReorderer(wait time.Duration, emit func(wire.Port, []byte) error, late *atomic.Uint64) *reorderer {
	return &reorderer{
		wait: wait, emit: emit, late: late, now: time.Now,
		resets: map[uint8]uint8{}, retired: map[[2]uint8]time.Time{}, lines: map[lineKey]*line{},
		fresh: map[uint8]bool{},
	}
}

// push hands frame on in order, holding it while an earlier frame is missing, and drops duplicates
// and frames whose gap was given up. Frames without a valid header go out at once.
func (r *reorderer) push(port wire.Port, frame []byte) error {
	h, ok := header(frame)
	if !ok || r.wait <= 0 {
		return r.emit(port, frame)
	}
	if reset, ok := r.resets[h.ChannelID]; ok && reset != h.ResetCount {
		if at, ok := r.retired[[2]uint8{h.ChannelID, h.ResetCount}]; ok && r.now().Sub(at) < retiredFor {
			r.late.Add(1) // a straggler from the session just replaced
			return r.expire()
		}
		// A new session spans every port, so the old one's held frames all go first.
		if err := r.releaseChannel(h.ChannelID); err != nil {
			return err
		}
		r.retired[[2]uint8{h.ChannelID, reset}] = r.now()
		r.fresh[h.ChannelID] = true
	}
	r.resets[h.ChannelID] = h.ResetCount
	k := lineKey{h.ChannelID, port}
	l := r.lines[k]
	if l != nil && h.Seq < l.next && l.next-h.Seq > lateWindow {
		if err := r.release(l); err != nil {
			return err
		}
		l = &line{port: port, next: h.Seq, held: map[uint64][]byte{}}
		r.lines[k] = l
	}
	if l == nil {
		l = &line{port: port, next: h.Seq, held: map[uint64][]byte{}}
		if r.fresh[h.ChannelID] {
			l.next = 0 // Sequence Numbers restart at 0, so an earlier frame may still come
		}
		r.lines[k] = l
	}
	switch {
	case h.Seq < l.next:
		r.late.Add(1)
	case h.Seq == l.next:
		l.next++
		if err := r.emit(port, frame); err != nil {
			return err
		}
		if err := r.drain(l); err != nil {
			return err
		}
	default:
		if len(l.held) == 0 {
			l.since = r.now()
		}
		l.held[h.Seq] = slices.Clone(frame) // a frame aliases its whole message
		if len(l.held) > maxHeld {
			if err := r.skip(l); err != nil {
				return err
			}
		}
	}
	return r.expire()
}

// expire gives up gaps older than wait.
func (r *reorderer) expire() error {
	now := r.now()
	for _, l := range r.lines {
		for len(l.held) > 0 && now.Sub(l.since) >= r.wait {
			if err := r.skip(l); err != nil {
				return err
			}
		}
	}
	return nil
}

// flush releases every held frame in order, for when the gaps can no longer fill. The lines
// restart, since the server may have skipped ahead.
func (r *reorderer) flush() error {
	for k, l := range r.lines {
		if err := r.release(l); err != nil {
			return err
		}
		delete(r.lines, k)
	}
	clear(r.fresh)
	return nil
}

func (r *reorderer) releaseChannel(ch uint8) error {
	for k, l := range r.lines {
		if k.ch == ch {
			if err := r.release(l); err != nil {
				return err
			}
			delete(r.lines, k)
		}
	}
	return nil
}

// release sends every held frame of l in order.
func (r *reorderer) release(l *line) error {
	if len(l.held) == 0 {
		return nil
	}
	seqs := slices.Sorted(maps.Keys(l.held))
	held := l.held
	l.held, l.next = map[uint64][]byte{}, seqs[len(seqs)-1]+1
	for _, s := range seqs {
		if err := r.emit(l.port, held[s]); err != nil {
			return err
		}
	}
	return nil
}

// skip gives up the line's first gap and sends the frames after it.
func (r *reorderer) skip(l *line) error {
	l.next = slices.Min(slices.Collect(maps.Keys(l.held)))
	l.since = r.now()
	return r.drain(l)
}

func (r *reorderer) drain(l *line) error {
	if len(l.held) == 0 {
		return nil
	}
	for {
		f, ok := l.held[l.next]
		if !ok {
			break
		}
		l.since = r.now() // the next gap, if any, opens now
		delete(l.held, l.next)
		l.next++
		if err := r.emit(l.port, f); err != nil {
			return err
		}
	}
	return nil
}

// deadline is when the oldest open gap is due to be given up.
func (r *reorderer) deadline() (time.Time, bool) {
	var d time.Time
	for _, l := range r.lines {
		if len(l.held) > 0 && (d.IsZero() || l.since.Before(d)) {
			d = l.since
		}
	}
	return d.Add(r.wait), !d.IsZero()
}

// header reads the frame header of either feed.
func header(frame []byte) (wire.FrameHeader, bool) {
	h, _, err := wire.ParseFrameAs(wire.MagicMBO, frame)
	if errors.Is(err, wire.ErrBadMagic) {
		h, _, err = wire.ParseFrameAs(wire.MagicTOB, frame)
	}
	return h, err == nil
}
