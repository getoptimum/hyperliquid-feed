package client

import (
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

// maxHeld bounds the frames held per (channel, port); past it the oldest gap is given up early.
const maxHeld = 4096

// reorderer restores Sequence Number order per (channel, port). A relay forwards whichever copy of a
// message reaches it first over several paths, so a message can overtake the one before it.
type reorderer struct {
	wait    time.Duration
	emit    func(wire.Port, []byte) error
	now     func() time.Time
	lines   map[lineKey]*line
	pending int // lines holding frames
}

type lineKey struct {
	ch   uint8
	port wire.Port
}

type line struct {
	port  wire.Port
	reset uint8
	next  uint64
	held  map[uint64][]byte
	since time.Time // when the current gap opened
}

func newReorderer(wait time.Duration, emit func(wire.Port, []byte) error) *reorderer {
	return &reorderer{wait: wait, emit: emit, now: time.Now, lines: map[lineKey]*line{}}
}

// push hands frame on in order, holding it while an earlier frame is missing. Frames behind the
// line, and frames without a valid header, go out at once: the consumer decides what they mean.
func (r *reorderer) push(port wire.Port, frame []byte) error {
	h, ok := header(frame)
	if !ok || r.wait <= 0 {
		return r.emit(port, frame)
	}
	k := lineKey{h.ChannelID, port}
	l := r.lines[k]
	if l != nil && l.reset != h.ResetCount {
		if err := r.release(l); err != nil {
			return err
		}
		l = nil
	}
	if l == nil {
		l = &line{port: port, reset: h.ResetCount, next: h.Seq, held: map[uint64][]byte{}}
		r.lines[k] = l
	}
	switch {
	case h.Seq < l.next:
		if err := r.emit(port, frame); err != nil {
			return err
		}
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
			r.pending++
		}
		l.held[h.Seq] = frame
		if len(l.held) > maxHeld {
			if err := r.skip(l); err != nil {
				return err
			}
		}
	}
	return r.expire()
}

// expire gives up gaps older than wait. It runs on arrival, so a gap ends no later than the next
// message after wait.
func (r *reorderer) expire() error {
	if r.pending == 0 {
		return nil
	}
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

// flush releases every held frame in order, for when the gaps can no longer fill.
func (r *reorderer) flush() error {
	for _, l := range r.lines {
		if err := r.release(l); err != nil {
			return err
		}
	}
	return nil
}

func (r *reorderer) release(l *line) error {
	for len(l.held) > 0 {
		if err := r.skip(l); err != nil {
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
		delete(l.held, l.next)
		l.next++
		if err := r.emit(l.port, f); err != nil {
			return err
		}
	}
	if len(l.held) == 0 {
		r.pending--
	}
	return nil
}

// header reads the frame header of either feed.
func header(frame []byte) (wire.FrameHeader, bool) {
	h, _, err := wire.ParseFrameAs(wire.MagicMBO, frame)
	if errors.Is(err, wire.ErrBadMagic) {
		h, _, err = wire.ParseFrameAs(wire.MagicTOB, frame)
	}
	return h, err == nil
}
