package client

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/sha1" // RFC 6455 fixes SHA-1 for Sec-WebSocket-Accept
	"encoding/base64"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getoptimum/hyperliquid-feed/internal/wiretest"
	"github.com/getoptimum/hyperliquid-feed/wire"
)

const testKey = "ofk_test"

// server is a feed endpoint written by hand, so it can send pre-compressed RSV1 frames as the
// production relays do, echo any subprotocol, and fail the handshake with any status.
type server struct {
	deflate bool   // require permessage-deflate and send each payload compressed
	echo    string // subprotocol to echo; "" echoes none
	status  int    // non-zero fails the handshake with this status
	hangUp  bool   // close the connection after the payloads
	payload [][]byte
	text    map[int]bool // payload indexes sent as uncompressed text, like a lag notice
	conns   atomic.Int32
	offer   atomic.Pointer[string] // the client's last Sec-WebSocket-Extensions
	query   atomic.Pointer[string] // the client's last request query
}

func (s *server) start(tb testing.TB) string {
	tb.Helper()
	release := make(chan struct{})
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.conns.Add(1)
		ext := r.Header.Get("Sec-WebSocket-Extensions")
		s.offer.Store(&ext)
		q := r.URL.RawQuery
		s.query.Store(&q)
		if s.status != 0 || (s.deflate && !strings.Contains(ext, "permessage-deflate")) {
			http.Error(w, "refused", max(s.status, http.StatusBadRequest))
			return
		}
		h := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		w.Header().Set("Upgrade", "websocket")
		w.Header().Set("Connection", "Upgrade")
		w.Header().Set("Sec-WebSocket-Accept", base64.StdEncoding.EncodeToString(h[:]))
		if s.echo != "" {
			w.Header().Set("Sec-WebSocket-Protocol", s.echo)
		}
		if s.deflate {
			w.Header().Set("Sec-WebSocket-Extensions", "permessage-deflate; server_no_context_takeover; client_no_context_takeover")
		}
		w.WriteHeader(http.StatusSwitchingProtocols)
		nc, brw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = nc.Close() }()
		for i, p := range s.payload {
			first := byte(0x80 | 0x2) // FIN, binary
			if s.text[i] {
				first = 0x80 | 0x1
			} else if s.deflate {
				first |= 0x40 // RSV1: compressed
				p = compress(tb, p)
			}
			_, _ = brw.Write(frameHeader(first, len(p)))
			_, _ = brw.Write(p)
		}
		if brw.Flush() != nil || s.hangUp {
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	tb.Cleanup(func() { close(release); hs.Close() })
	return "ws" + strings.TrimPrefix(hs.URL, "http")
}

// compress deflates p on its own, as permessage-deflate without context takeover does.
func compress(tb testing.TB, p []byte) []byte {
	tb.Helper()
	var b bytes.Buffer
	w, err := flate.NewWriter(&b, flate.BestSpeed)
	if err != nil {
		tb.Fatal(err)
	}
	_, _ = w.Write(p)
	if err := w.Flush(); err != nil {
		tb.Fatal(err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte{0, 0, 0xff, 0xff})
}

func frameHeader(first byte, n int) []byte {
	b := []byte{first}
	switch {
	case n < 126:
		return append(b, byte(n))
	case n < 1<<16:
		return binary.BigEndian.AppendUint16(append(b, 126), uint16(n))
	default:
		return binary.BigEndian.AppendUint64(append(b, 127), uint64(n))
	}
}

// feed returns two container messages holding three frames, and the frames in order.
func feed() (msgs, frames [][]byte) {
	w := wiretest.NewFrameWriter(1, wire.PortMktdata)
	f1 := w.Frame(wire.OrderAdd{InstrumentID: 1, OrderID: 7, Price: 100, Quantity: 2})
	f2 := w.Frame(wire.BatchBoundary{BatchID: 1})
	f3 := wiretest.NewFrameWriter(1, wire.PortRefdata).Frame(wire.InstrumentDefinition{InstrumentID: 1, Symbol: wiretest.Symbol("BTC")})
	m1 := wiretest.AppendContainer(wiretest.AppendContainer(nil, wire.PortMktdata, f1), wire.PortMktdata, f2)
	return [][]byte{m1, wiretest.AppendContainer(nil, wire.PortRefdata, f3)}, [][]byte{f1, f2, f3}
}

var errStop = errors.New("stop")

// collect subscribes until n frames arrived and returns them.
func collect(t *testing.T, url string, n int, st *Stats) ([][]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got [][]byte
	err := Subscribe(ctx, Options{
		URL: url, Key: testKey, Stats: st, IdleTimeout: time.Second, MinBackoff: time.Millisecond,
		OnFrame: func(_ wire.Port, f []byte) error {
			got = append(got, bytes.Clone(f))
			if len(got) == n {
				return errStop
			}
			return nil
		},
	})
	return got, err
}

func TestSubscribe(t *testing.T) {
	msgs, frames := feed()
	for _, deflate := range []bool{true, false} {
		t.Run(map[bool]string{true: "deflate", false: "uncompressed"}[deflate], func(t *testing.T) {
			s := &server{deflate: deflate, echo: "bearer." + testKey, payload: msgs}
			got, err := collect(t, s.start(t), len(frames), nil)
			if !errors.Is(err, errStop) {
				t.Fatalf("Subscribe = %v", err)
			}
			for i := range frames {
				if !bytes.Equal(got[i], frames[i]) {
					t.Fatalf("frame %d differs", i)
				}
			}
		})
	}
}

// The relays deflate each message with a full window and no context, and refuse other offers.
func TestDialOffersNoContextTakeover(t *testing.T) {
	msgs, frames := feed()
	s := &server{deflate: true, echo: "bearer." + testKey, payload: msgs}
	if _, err := collect(t, s.start(t), len(frames), nil); !errors.Is(err, errStop) {
		t.Fatal(err)
	}
	offer := *s.offer.Load()
	for _, p := range []string{"permessage-deflate", "client_no_context_takeover", "server_no_context_takeover"} {
		if !strings.Contains(offer, p) {
			t.Errorf("offer %q lacks %s", offer, p)
		}
	}
	if strings.Contains(offer, "server_max_window_bits") {
		t.Errorf("offer %q limits the server window, which the relays cannot honor", offer)
	}
}

func TestSubscribeReconnects(t *testing.T) {
	msgs, frames := feed()
	s := &server{deflate: true, echo: "bearer." + testKey, payload: msgs, hangUp: true}
	var st Stats
	got, err := collect(t, s.start(t), 2*len(frames), &st)
	if !errors.Is(err, errStop) || len(got) != 2*len(frames) || st.Reconnects.Load() == 0 || s.conns.Load() < 2 {
		t.Fatalf("err %v, %d frames, %d reconnects, %d conns", err, len(got), st.Reconnects.Load(), s.conns.Load())
	}
}

func TestSubscribeCountsMalformed(t *testing.T) {
	msgs, frames := feed()
	s := &server{deflate: true, echo: "bearer." + testKey, payload: append([][]byte{{9, 9, 9}}, msgs...)}
	var st Stats
	if _, err := collect(t, s.start(t), len(frames), &st); !errors.Is(err, errStop) {
		t.Fatal(err)
	}
	if st.Malformed.Load() != 1 || st.Messages.Load() != 3 || st.Frames.Load() != 3 {
		t.Fatalf("malformed %d, messages %d, frames %d", st.Malformed.Load(), st.Messages.Load(), st.Frames.Load())
	}
}

func TestHandshakeErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    *server
		want error
	}{
		{"compression required", &server{status: http.StatusBadRequest}, ErrCompressionRequired},
		{"unauthorized", &server{status: http.StatusUnauthorized}, ErrKeyRejected},
		{"forbidden", &server{status: http.StatusForbidden}, ErrKeyRejected},
		{"no echo", &server{deflate: true}, ErrNotSelected},
		{"case-folded echo", &server{deflate: true, echo: "bearer.OFK_TEST"}, ErrNotSelected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			url := tc.s.start(t)
			if _, err := collect(t, url, 1, nil); !errors.Is(err, tc.want) {
				t.Fatalf("Subscribe = %v, want %v", err, tc.want)
			}
			if tc.s.conns.Load() != 1 {
				t.Fatalf("%d attempts; a handshake error must not be retried", tc.s.conns.Load())
			}
		})
	}
	for _, k := range []string{"", "a b", "ofk\n"} {
		if _, err := Dial(context.Background(), "ws://127.0.0.1:1", k); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("Dial with key %q = %v, want ErrInvalidKey", k, err)
		}
	}
	for _, u := range []string{"", "turbo.example", "http://x/hl-mbo", "ws:///hl-mbo"} {
		err := Subscribe(context.Background(), Options{URL: u, Key: testKey, OnFrame: func(wire.Port, []byte) error { return nil }})
		if err == nil || !strings.Contains(err.Error(), "want ws://") {
			t.Fatalf("Subscribe with URL %q = %v, want an immediate URL error", u, err)
		}
	}
	s := &server{deflate: true}
	err := Subscribe(context.Background(), Options{URL: s.start(t), Key: "a b", OnFrame: func(wire.Port, []byte) error { return nil }})
	if !errors.Is(err, ErrInvalidKey) || s.conns.Load() != 0 {
		t.Fatalf("Subscribe with a bad key = %v after %d attempts; want ErrInvalidKey at once", err, s.conns.Load())
	}
}

func TestOnFrameErrorWinsOverCancel(t *testing.T) {
	msgs, _ := feed()
	s := &server{deflate: true, echo: "bearer." + testKey, payload: msgs}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := Subscribe(ctx, Options{URL: s.start(t), Key: testKey, OnFrame: func(wire.Port, []byte) error {
		cancel()
		return errStop
	}})
	if !errors.Is(err, errStop) {
		t.Fatalf("Subscribe = %v, want OnFrame's error", err)
	}
}

func TestEndpoint(t *testing.T) {
	for _, c := range [][3]string{
		{"cmh", "mbo", "wss://turbo-cmh.getoptimum.io/hl-mbo"},
		{"lhr", "mbo", "wss://turbo-lhr.getoptimum.io/hl-mbo"},
		{"nrt", "tob", "wss://turbo-nrt.getoptimum.io/hl-tob"},
		{"iad", "mbo-xyz", "wss://turbo-iad.getoptimum.io/hl-mbo-xyz"},
		{"nrt", "tob-hip4", "wss://turbo-nrt.getoptimum.io/hl-tob-hip4"},
		{"nrt", "tob-xyz", "wss://turbo-nrt.getoptimum.io/hl-tob-xyz"},
	} {
		if u, err := Endpoint(c[0], c[1]); err != nil || u != c[2] {
			t.Errorf("Endpoint(%q, %q) = %q, %v; want %q", c[0], c[1], u, err, c[2])
		}
	}
	for _, c := range [][2]string{{"lon", "mbo"}, {"cmh", "l2"}, {"cmh", "xyz"}, {"cmh", "hl-mbo"}} {
		if _, err := Endpoint(c[0], c[1]); err == nil {
			t.Errorf("%v accepted", c)
		}
	}
	for f, tob := range map[string]bool{"mbo": false, "mbo-xyz": false, "mbo-hip4": false, "tob": true, "tob-xyz": true, "tob-hip4": true} {
		if IsTOB(f) != tob {
			t.Errorf("IsTOB(%q) = %v", f, !tob)
		}
	}
}

func TestKeyRejectedNamesRegion(t *testing.T) {
	for u, want := range map[string]string{
		"wss://turbo-cmh.getoptimum.io/hl-mbo":     "cmh takes Global keys and keys that include the Americas region (Tokyo: nrt)",
		"wss://turbo-iad.getoptimum.io/hl-tob-xyz": "iad takes Global keys and keys that include the Americas region (Tokyo: nrt)",
		"wss://turbo-nrt.getoptimum.io/hl-mbo":     "nrt takes Global keys and keys that include the Tokyo region (Americas: cmh, iad)",
		"wss://turbo-lhr.getoptimum.io/hl-mbo":     "lhr takes Global keys and keys that include the London region (Americas: cmh, iad; Tokyo: nrt)",
		"ws://127.0.0.1:1/hl-mbo":                  "not valid in this metro's region",
	} {
		err := keyRejected(u)
		if !errors.Is(err, ErrKeyRejected) || !strings.Contains(err.Error(), want) {
			t.Errorf("keyRejected(%q) = %v, want ErrKeyRejected naming %q", u, err, want)
		}
	}
	for _, cause := range []string{"missing", "mistyped", "not enabled for this feed", "region"} {
		if !strings.Contains(ErrKeyRejected.Error(), cause) {
			t.Errorf("ErrKeyRejected does not say the key may be %s", cause)
		}
	}
}

func TestReadKeyFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "k")
	for _, tc := range []struct{ body, want string }{
		{"ofk_abc\n", "ofk_abc"},
		{"a b\n", ""},
		{"ofk_a\nofk_b\n", ""},
		{"", ""},
		{" \n", ""},
		{"\ufeffofk_abc\n", ""},
		{"ofk_a,ofk_b", ""},
	} {
		if err := os.WriteFile(p, []byte(tc.body), 0o600); err != nil {
			t.Fatal(err)
		}
		k, err := ReadKeyFile(p)
		if k != tc.want || (tc.want == "") != (err != nil) {
			t.Errorf("ReadKeyFile(%q) = %q, %v; want %q", tc.body, k, err, tc.want)
		}
	}
	// The error names what is really in the file: a byte order mark, or a stray Latin-1 byte.
	for body, want := range map[string]string{"\ufeffofk_abc\n": `"\ufeff"`, "ofk_\xe9\n": `"\xe9"`} {
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadKeyFile(p); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ReadKeyFile(%q) error %v, want it to name %s", body, err, want)
		}
	}
}

// Replay asks the relay for the feed's recent messages with ?replay=1; without it the URL is unchanged.
func TestReplayQuery(t *testing.T) {
	for _, replay := range []bool{false, true} {
		s := &server{deflate: true, echo: "bearer." + testKey, payload: [][]byte{feed1()}}
		u := s.start(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := Subscribe(ctx, Options{
			URL: u + "/hl-mbo", Key: testKey, Replay: replay, OnFrame: func(wire.Port, []byte) error { return errStop },
		})
		cancel()
		if !errors.Is(err, errStop) {
			t.Fatalf("Subscribe = %v", err)
		}
		want := map[bool]string{false: "", true: "replay=1"}[replay]
		if got := *s.query.Load(); got != want {
			t.Errorf("replay %t: query %q, want %q", replay, got, want)
		}
	}
	if got := withReplay("wss://turbo-cmh.getoptimum.io/hl-mbo?token=x"); got != "wss://turbo-cmh.getoptimum.io/hl-mbo?replay=1&token=x" {
		t.Errorf("withReplay keeps other parameters: %s", got)
	}
}

func feed1() []byte {
	msgs, _ := feed()
	return msgs[0]
}

// With Replay, frames a reconnect's replay repeats are delivered once and counted as late.
func TestReplayDropsWhatWasDelivered(t *testing.T) {
	msgs, frames := feed()
	s := &server{deflate: true, echo: "bearer." + testKey, payload: msgs, hangUp: true} // every session replays it all
	var st Stats
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got atomic.Int64
	done := make(chan error, 1)
	go func() {
		done <- Subscribe(ctx, Options{
			URL: s.start(t), Key: testKey, Replay: true, Stats: &st, MinBackoff: time.Millisecond,
			OnFrame: func(wire.Port, []byte) error { got.Add(1); return nil },
		})
	}()
	for st.Late.Load() < 2*uint64(len(frames)) && ctx.Err() == nil { // two reconnects' worth of repeats
		time.Sleep(time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatalf("reconnects did not replay: late %d, want %d", st.Late.Load(), 2*len(frames))
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe = %v, want context.Canceled", err)
	}
	if n := got.Load(); n != int64(len(frames)) {
		t.Fatalf("%d frames delivered across sessions, want each once (%d); late %d", n, len(frames), st.Late.Load())
	}
}
