// Package client subscribes to the Hyperliquid feeds: it authenticates with a key, negotiates
// permessage-deflate, reconnects with backoff, and hands each frame to the caller.
package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coder/websocket"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

// ReadLimit is the largest websocket message accepted. The feed splits messages at about 60 KB.
const ReadLimit = 1 << 20

// Handshake errors. Subscribe returns them at once instead of retrying.
var (
	ErrCompressionRequired = errors.New("client: server requires permessage-deflate (HTTP 400)")
	// The server answers a key used outside its region exactly as it answers an unknown key.
	ErrKeyRejected = errors.New("client: key rejected (HTTP 401 or 403): it is missing, mistyped, " +
		"not enabled for this feed, or not valid in this metro's region")
	ErrNotSelected = errors.New("client: server did not accept the bearer subprotocol")
	ErrInvalidKey  = errors.New("client: key is empty or holds a character a key cannot contain")
)

// feeds lists the feeds Endpoint accepts. hl-mbo and hl-tob carry Hyperliquid perpetuals (channel
// 1), hl-mbo-xyz and hl-tob-xyz trade.xyz perpetuals (channel 2), hl-mbo-hip4 and hl-tob-hip4 HIP-4
// outcome markets (channel 3).
var feeds = []string{"mbo", "tob", "mbo-xyz", "tob-xyz", "mbo-hip4", "tob-hip4"}

// IsTOB reports whether feed sends top-of-book frames ([wire.MagicTOB]) rather than MBO frames.
func IsTOB(feed string) bool { return strings.HasPrefix(feed, "tob") }

// Channel returns the Channel ID a feed carries: 1 Hyperliquid, 2 trade.xyz (-xyz), 3 HIP-4 (-hip4).
func Channel(feed string) uint8 {
	switch {
	case strings.HasSuffix(feed, "-xyz"):
		return 2
	case strings.HasSuffix(feed, "-hip4"):
		return 3
	}
	return 1
}

// regions maps each metro to the region a region-locked key must include to use it; Global keys work
// at every metro. lhr has no listed plan, so it is not advertised.
var regions = map[string]string{"cmh": "Americas", "iad": "Americas", "nrt": "Tokyo", "lhr": "London"}

// Endpoint returns the feed URL for a metro (nrt, iad or cmh; lhr is not generally available) and
// a feed (mbo, tob, mbo-xyz or tob-xyz).
func Endpoint(metro, feed string) (string, error) {
	if regions[metro] == "" {
		return "", fmt.Errorf("client: unknown metro %q, want nrt, iad or cmh", metro)
	}
	if !slices.Contains(feeds, feed) {
		return "", fmt.Errorf("client: unknown feed %q, want mbo, tob, mbo-xyz, tob-xyz, mbo-hip4 or tob-hip4", feed)
	}
	return "wss://turbo-" + metro + ".getoptimum.io/hl-" + feed, nil
}

// keyRejected adds the metro's region to ErrKeyRejected, since a key locked to another region is
// refused just like a bad key.
func keyRejected(feedURL string) error {
	u, err := url.Parse(feedURL)
	if err != nil {
		return ErrKeyRejected
	}
	metro, ok := strings.CutPrefix(strings.TrimSuffix(u.Hostname(), ".getoptimum.io"), "turbo-")
	region := regions[metro]
	if !ok || region == "" {
		return ErrKeyRejected
	}
	return fmt.Errorf("%w; %s takes Global keys and keys that include the %s region (%s)",
		ErrKeyRejected, metro, region, elsewhere[region])
}

// elsewhere names the metros serving the other listed regions; lhr is left out because it is not advertised.
var elsewhere = map[string]string{
	"Americas": "Tokyo: nrt",
	"Tokyo":    "Americas: cmh, iad",
	"London":   "Americas: cmh, iad; Tokyo: nrt",
}

// Dial connects to feedURL with key, sent as the websocket subprotocol "bearer.<key>", and offers
// permessage-deflate without context takeover, which compressed feeds require.
func Dial(ctx context.Context, feedURL, key string) (*websocket.Conn, error) {
	if key == "" || strings.IndexFunc(key, notToken) >= 0 {
		return nil, ErrInvalidKey
	}
	c, resp, err := websocket.Dial(ctx, feedURL, &websocket.DialOptions{
		Subprotocols:    []string{"bearer." + key},
		CompressionMode: websocket.CompressionNoContextTakeover,
	})
	if err != nil {
		if resp != nil {
			switch resp.StatusCode {
			case http.StatusBadRequest:
				return nil, ErrCompressionRequired
			case http.StatusUnauthorized, http.StatusForbidden:
				return nil, keyRejected(feedURL)
			}
		}
		return nil, fmt.Errorf("client: dial: %w", err)
	}
	// coder/websocket accepts a case-folded echo, but keys are case-sensitive.
	if c.Subprotocol() != "bearer."+key {
		_ = c.CloseNow()
		return nil, ErrNotSelected
	}
	c.SetReadLimit(ReadLimit)
	return c, nil
}

// ReadKeyFile reads a key file holding exactly one key on one line.
func ReadKeyFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	key := strings.TrimSpace(string(b))
	if key == "" {
		return "", fmt.Errorf("key file %s: want one key on one line", path)
	}
	// A subprotocol must be an HTTP token; anything else fails the handshake far from its cause.
	if i := strings.IndexFunc(key, notToken); i >= 0 {
		r, n := utf8.DecodeRuneInString(key[i:])
		if unicode.IsSpace(r) {
			return "", fmt.Errorf("key file %s: want one key on one line", path)
		}
		return "", fmt.Errorf("key file %s: the key holds %q, which a key cannot contain", path, key[i:i+n])
	}
	return key, nil
}

func notToken(r rune) bool {
	switch {
	case '0' <= r && r <= '9', 'a' <= r && r <= 'z', 'A' <= r && r <= 'Z':
		return false
	}
	return !strings.ContainsRune("!#$%&'*+-.^_`|~", r)
}

// Stats counts what Subscribe received. It is safe to read while Subscribe runs.
type Stats struct {
	Messages   atomic.Uint64
	Frames     atomic.Uint64
	Malformed  atomic.Uint64 // binary messages that were not a valid container, delivered nothing
	Notices    atomic.Uint64 // text messages: the server's notice that it skipped this client ahead
	Late       atomic.Uint64 // frames dropped: duplicates, from a given-up gap, or of an earlier session
	Duplicates atomic.Uint64 // SubscribeAll only: frames another feed delivered, or a left session's undelivered tail
	Reconnects atomic.Uint64
}

// Options configure Subscribe. URL, Key and OnFrame are required.
type Options struct {
	URL string
	Key string
	// OnFrame receives each frame once, in Sequence Number order per channel and port. A frame that
	// overtook an earlier one waits for it (ReorderWait); once that gap is given up, a frame from it
	// is dropped and counted in Stats.Late. frame is valid only during the call. A non-nil error
	// ends Subscribe with that error.
	OnFrame func(port wire.Port, frame []byte) error
	Stats   *Stats       // optional
	Logger  *slog.Logger // optional; connection events at Info, failures at Warn

	IdleTimeout time.Duration // reconnect after this long without a message; default 5s
	MinBackoff  time.Duration // default 250ms
	MaxBackoff  time.Duration // default 10s
	// ReorderWait is how long a frame that overtook an earlier one waits for it; default 2ms,
	// negative disables reordering and dropping duplicates, late frames and session stragglers.
	ReorderWait time.Duration
	// Replay asks the relay for the feed's recent messages on every (re)connect (?replay=1), so books
	// can be built at once instead of after a snapshot cycle, and a reconnect's gap is filled. The
	// replayed frames overlap what was already received, possibly from before a publisher restart; those,
	// and the undelivered tail of a session already left, are dropped and counted in Stats.Late (unless
	// ReorderWait is negative, which keeps every frame). A session's frames are compared with another's
	// Send Timestamps only with a wire.StragglerWindow margin, so a publisher clock running more than
	// that behind the other can let a left session's tail through.
	Replay bool
}

// stableAfter is how long a session must last to reset the backoff.
const stableAfter = 10 * time.Second

// Subscribe keeps a session to opts.URL until ctx ends, reconnecting with backoff, and returns
// ctx.Err(), a handshake or key error (ErrCompressionRequired, ErrKeyRejected, ErrNotSelected,
// ErrInvalidKey), or OnFrame's error. Malformed messages are counted and skipped.
func Subscribe(ctx context.Context, opts Options) error {
	if opts.OnFrame == nil {
		return errors.New("client: OnFrame is required")
	}
	if u, err := url.Parse(opts.URL); err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
		return fmt.Errorf("client: URL %q: want ws:// or wss://host/path", opts.URL)
	}
	if opts.Stats == nil {
		opts.Stats = &Stats{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	opts.IdleTimeout = orDefault(opts.IdleTimeout, 5*time.Second)
	opts.MinBackoff = orDefault(opts.MinBackoff, 250*time.Millisecond)
	opts.MaxBackoff = orDefault(opts.MaxBackoff, 10*time.Second)
	opts.MinBackoff = min(opts.MinBackoff, opts.MaxBackoff)
	if opts.ReorderWait == 0 {
		opts.ReorderWait = 2 * time.Millisecond
	}

	if opts.Replay && opts.ReorderWait >= 0 {
		// A reconnect's replay starts below what was delivered; the reorderer is per session, so this mark is not.
		d, onFrame := newDedup(), opts.OnFrame
		opts.OnFrame = func(port wire.Port, frame []byte) error {
			if d.seen(port, frame) {
				opts.Stats.Late.Add(1)
				return nil
			}
			return onFrame(port, frame)
		}
	}
	backoff := opts.MinBackoff
	for {
		connected, err := session(ctx, &opts)
		var fe frameError
		switch {
		case errors.As(err, &fe):
			return fe.err
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, ErrCompressionRequired), errors.Is(err, ErrKeyRejected), errors.Is(err, ErrNotSelected),
			errors.Is(err, ErrInvalidKey):
			return err
		}
		if !connected.IsZero() && time.Since(connected) >= stableAfter {
			backoff = opts.MinBackoff
		}
		opts.Logger.Warn("session ended; reconnecting", "url", opts.URL, "in", backoff, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, opts.MaxBackoff)
		opts.Stats.Reconnects.Add(1)
	}
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

type frameError struct{ err error }

func (e frameError) Error() string { return e.err.Error() }

type read struct {
	typ websocket.MessageType
	msg []byte
	err error
	at  time.Time
}

// withReplay adds ?replay=1 to a feed URL Subscribe already validated.
func withReplay(feedURL string) string {
	u, err := url.Parse(feedURL)
	if err != nil {
		return feedURL
	}
	q := u.Query()
	q.Set("replay", "1")
	u.RawQuery = q.Encode()
	return u.String()
}

// session returns when it connected (zero if it did not) and why it ended.
func session(ctx context.Context, o *Options) (time.Time, error) {
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	u := o.URL
	if o.Replay {
		u = withReplay(u)
	}
	c, err := Dial(dctx, u, o.Key)
	cancel()
	if err != nil {
		return time.Time{}, err
	}
	connected := time.Now()
	defer func() { _ = c.CloseNow() }()
	o.Logger.Info("connected", "url", o.URL)

	// Reads run on their own goroutine so a held gap can be given up while no message arrives.
	sctx, stop := context.WithCancel(ctx)
	defer stop()
	reads := make(chan read)
	go func() {
		for {
			typ, msg, err := c.Read(sctx)
			select {
			case reads <- read{typ, msg, err, time.Now()}:
			case <-sctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	r := newReorderer(o.ReorderWait, o.OnFrame, &o.Stats.Late)
	idle := time.NewTimer(o.IdleTimeout)
	defer idle.Stop()
	gap := time.NewTimer(0)
	gap.Stop()
	defer gap.Stop()
	for {
		var gapC <-chan time.Time
		d, held := r.deadline()
		if held {
			gap.Reset(time.Until(d))
			gapC = gap.C
		}
		var rd read
		got := true
		select {
		case <-ctx.Done():
			if err := r.flush(); err != nil {
				return connected, frameError{err}
			}
			return connected, ctx.Err()
		case <-gapC:
			select {
			case rd = <-reads:
			default:
				got = false
			}
		case <-idle.C:
			// A message that came while OnFrame ran is not silence.
			select {
			case rd = <-reads:
			default:
				rd.err = fmt.Errorf("no message for %s", o.IdleTimeout)
			}
		case rd = <-reads:
		}
		// A message read before a frame's deadline may still fill its gap, so the cutoff is its read time.
		cutoff := r.now()
		if got {
			cutoff = rd.at
		}
		if held && !cutoff.Before(d) {
			if err := r.expire(cutoff); err != nil {
				return connected, frameError{err}
			}
		}
		if !got {
			continue
		}
		if rd.err != nil {
			if ferr := r.flush(); ferr != nil {
				return connected, frameError{ferr}
			}
			return connected, rd.err
		}
		if err := handle(o, r, rd); err != nil {
			return connected, err
		}
		idle.Reset(o.IdleTimeout) // a slow OnFrame is not a silent connection
	}
}

func handle(o *Options, r *reorderer, rd read) error {
	o.Stats.Messages.Add(1)
	if rd.typ != websocket.MessageBinary {
		// Messages were skipped, so held gaps will not fill.
		o.Stats.Notices.Add(1)
		if err := r.flush(); err != nil {
			return frameError{err}
		}
		return nil
	}
	var ferr error
	err := wire.SplitContainer(rd.msg, func(port wire.Port, frame []byte) error {
		o.Stats.Frames.Add(1)
		ferr = r.push(port, frame, rd.at)
		return ferr
	})
	if ferr != nil {
		return frameError{ferr}
	}
	if err != nil {
		o.Stats.Malformed.Add(1)
	}
	return nil
}
