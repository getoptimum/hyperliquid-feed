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
)

// reorderer restores Sequence Number order per (channel, port). A relay forwards whichever copy of a
// message reaches it first over several paths, so a message can overtake the one before it.
type reorderer struct {
	wait   time.Duration
	emit   func(wire.Port, []byte) error
	late   *atomic.Uint64
	now    func() time.Time
	resets map[uint8]era // current session per channel
	lines  map[lineKey]*line
	fresh  map[uint8]bool // channels whose session began here, so every line starts at 0
}

type era struct {
	reset  uint8
	sendTs uint64 // Send Timestamp of the first frame seen from it
}

type lineKey struct {
	ch   uint8
	port wire.Port
}

type line struct {
	port wire.Port
	next uint64
	held map[uint64]heldFrame
}

type heldFrame struct {
	frame []byte
	at    time.Time // arrival: a frame waits at most wait from here
}

func newReorderer(wait time.Duration, emit func(wire.Port, []byte) error, late *atomic.Uint64) *reorderer {
	return &reorderer{
		wait: wait, emit: emit, late: late, now: time.Now,
		resets: map[uint8]era{}, lines: map[lineKey]*line{},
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
	if cur, ok := r.resets[h.ChannelID]; !ok {
		r.resets[h.ChannelID] = era{h.ResetCount, h.SendTsNs}
	} else if cur.reset != h.ResetCount {
		if wire.Straggler(h, cur.reset, cur.sendTs) {
			r.late.Add(1)
			return r.expire()
		}
		// A new session spans every port, so the old one's held frames all go first.
		if err := r.releaseChannel(h.ChannelID); err != nil {
			return err
		}
		r.resets[h.ChannelID] = era{h.ResetCount, h.SendTsNs}
		r.fresh[h.ChannelID] = true
	}
	k := lineKey{h.ChannelID, port}
	l := r.lines[k]
	if l != nil && h.Seq < l.next && l.next-h.Seq > lateWindow {
		if err := r.release(l); err != nil {
			return err
		}
		l = &line{port: port, next: h.Seq, held: map[uint64]heldFrame{}}
		r.lines[k] = l
	}
	if l == nil {
		l = &line{port: port, next: h.Seq, held: map[uint64]heldFrame{}}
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
		l.held[h.Seq] = heldFrame{slices.Clone(frame), r.now()} // a frame aliases its whole message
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
		for len(l.held) > 0 {
			if _, f := first(l); now.Sub(f.at) < r.wait {
				break
			}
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
	l.held, l.next = map[uint64]heldFrame{}, seqs[len(seqs)-1]+1
	for _, s := range seqs {
		if err := r.emit(l.port, held[s].frame); err != nil {
			return err
		}
	}
	return nil
}

// skip gives up the line's first gap and sends the frames after it.
func (r *reorderer) skip(l *line) error {
	l.next, _ = first(l)
	return r.drain(l)
}

// first is the lowest held frame, the one right after the line's gap.
func first(l *line) (uint64, heldFrame) {
	var seq uint64
	var f heldFrame
	for s, h := range l.held {
		if f.frame == nil || s < seq {
			seq, f = s, h
		}
	}
	return seq, f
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
		delete(l.held, l.next)
		l.next++
		if err := r.emit(l.port, f.frame); err != nil {
			return err
		}
	}
	return nil
}

// deadline is when the oldest open gap is due to be given up.
func (r *reorderer) deadline() (time.Time, bool) {
	var d time.Time
	for _, l := range r.lines {
		if len(l.held) == 0 {
			continue
		}
		if _, f := first(l); d.IsZero() || f.at.Before(d) {
			d = f.at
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
