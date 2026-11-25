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
	wait  time.Duration
	emit  func(wire.Port, []byte) error
	late  *atomic.Uint64
	now   func() time.Time
	eras  map[uint8]*era // current session per channel
	lines map[lineKey]*line
}

type era struct {
	reset  uint8
	sendTs uint64 // Send Timestamp of the first frame seen from it
	fresh  bool   // the session began on this connection, so every line starts at 0
}

type lineKey struct {
	ch   uint8
	port wire.Port
}

type line struct {
	port   wire.Port
	next   uint64
	held   map[uint64]heldFrame
	oldest time.Time // earliest arrival among held
}

type heldFrame struct {
	frame []byte
	at    time.Time // a frame waits at most wait from its arrival
}

func newReorderer(wait time.Duration, emit func(wire.Port, []byte) error, late *atomic.Uint64) *reorderer {
	return &reorderer{
		wait: wait, emit: emit, late: late, now: time.Now,
		eras: map[uint8]*era{}, lines: map[lineKey]*line{},
	}
}

// push hands frame on in order, holding it while an earlier frame is missing, and drops duplicates
// and frames whose gap was given up. Frames without a valid header go out at once.
func (r *reorderer) push(port wire.Port, frame []byte) error {
	h, ok := header(frame)
	if !ok || r.wait <= 0 {
		return r.emit(port, frame)
	}
	e := r.eras[h.ChannelID]
	switch {
	case e == nil:
		r.eras[h.ChannelID] = &era{reset: h.ResetCount, sendTs: h.SendTsNs}
	case e.reset == h.ResetCount:
	case wire.Straggler(h, e.reset, e.sendTs):
		r.late.Add(1)
		return r.expire()
	default:
		// A new session spans every port, so the old one's held frames all go first.
		if err := r.releaseChannel(h.ChannelID); err != nil {
			return err
		}
		r.eras[h.ChannelID] = &era{reset: h.ResetCount, sendTs: h.SendTsNs, fresh: true}
	}
	l, err := r.line(lineKey{h.ChannelID, port}, h.Seq)
	if err != nil {
		return err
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
		if _, dup := l.held[h.Seq]; dup {
			r.late.Add(1)
			break
		}
		now := r.now()
		if len(l.held) == 0 {
			l.oldest = now
		}
		l.held[h.Seq] = heldFrame{slices.Clone(frame), now} // a frame aliases its whole message
		if len(l.held) > maxHeld {
			if err := r.giveUp(l, first(l)); err != nil {
				return err
			}
		}
	}
	return r.expire()
}

// line returns the line for k, starting one at seq if there is none.
func (r *reorderer) line(k lineKey, seq uint64) (*line, error) {
	l := r.lines[k]
	if l != nil && seq < l.next && l.next-seq > lateWindow {
		if err := r.release(l); err != nil {
			return nil, err
		}
		l = nil
	}
	if l == nil {
		l = &line{port: k.port, next: seq, held: map[uint64]heldFrame{}}
		if e := r.eras[k.ch]; e != nil && e.fresh {
			l.next = 0 // Sequence Numbers restart at 0, so an earlier frame may still come
		}
		r.lines[k] = l
	}
	return l, nil
}

// expire gives up every gap below a frame that has waited its full wait.
func (r *reorderer) expire() error {
	now := r.now()
	for _, l := range r.lines {
		if len(l.held) == 0 || now.Sub(l.oldest) < r.wait {
			continue
		}
		var upTo uint64
		for s, f := range l.held {
			if now.Sub(f.at) >= r.wait {
				upTo = max(upTo, s)
			}
		}
		if err := r.giveUp(l, upTo); err != nil {
			return err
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
	for _, e := range r.eras {
		e.fresh = false
	}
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

func (r *reorderer) release(l *line) error {
	if len(l.held) == 0 {
		return nil
	}
	return r.giveUp(l, slices.Max(slices.Collect(maps.Keys(l.held))))
}

// giveUp sends the held frames up to seq in order, skipping the gaps between them, then any
// frames that follow on without a gap.
func (r *reorderer) giveUp(l *line, seq uint64) error {
	var out []uint64
	for s := range l.held {
		if s <= seq {
			out = append(out, s)
		}
	}
	slices.Sort(out)
	for _, s := range out {
		f := l.held[s]
		delete(l.held, s)
		l.next = s + 1
		if err := r.emit(l.port, f.frame); err != nil {
			return err
		}
	}
	return r.drain(l)
}

func (r *reorderer) drain(l *line) error {
	n := len(l.held)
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
	if len(l.held) < n || len(l.held) == 0 {
		l.oldest = time.Time{}
		for _, f := range l.held {
			if l.oldest.IsZero() || f.at.Before(l.oldest) {
				l.oldest = f.at
			}
		}
	}
	return nil
}

// first is the lowest held Sequence Number, the frame right after the line's gap.
func first(l *line) uint64 {
	var seq uint64
	found := false
	for s := range l.held {
		if !found || s < seq {
			seq, found = s, true
		}
	}
	return seq
}

// deadline is when the oldest held frame is due to be given up.
func (r *reorderer) deadline() (time.Time, bool) {
	var d time.Time
	for _, l := range r.lines {
		if len(l.held) > 0 && (d.IsZero() || l.oldest.Before(d)) {
			d = l.oldest
		}
	}
	return d.Add(r.wait), !d.IsZero()
}

func header(frame []byte) (wire.FrameHeader, bool) {
	h, _, err := wire.ParseFrameAs(wire.MagicMBO, frame)
	if errors.Is(err, wire.ErrBadMagic) {
		h, _, err = wire.ParseFrameAs(wire.MagicTOB, frame)
	}
	return h, err == nil
}
