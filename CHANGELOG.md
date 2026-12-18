# Changelog

This project follows [Semantic Versioning](https://semver.org/). Before 1.0.0, a minor version may change the API.

## Unreleased

### Feeds

- The HIP-4 feeds, in early access in 0.3.0, now come with the trade.xyz (HIP-3) feeds at no extra cost. A key
  that carries `hl-mbo-xyz` also carries `hl-mbo-hip4`, and one that carries `hl-tob-xyz` also carries
  `hl-tob-hip4`, with the same connection allowance, regions and period. Each feed is its own websocket
  connection and counts against its own limit.

### `client` package

- When a reconnect's replay reaches back across a publisher restart, frames already delivered from either
  session are no longer delivered again, and the earlier session's undelivered tail is dropped rather than
  switching back to it. This applies to `Options.Replay` and `SubscribeAll`. A session never delivered from is
  still taken as new, even when sent long before the current one (its clock may run behind); if that was an
  older session after all, up to one second (`wire.StragglerWindow`) of the newer session's frames are dropped
  when it goes on. An earlier session's undelivered tail more than a second long can still get through if the
  newer session's publisher clock runs more than a second behind the earlier one's.

## 0.3.0 (2026-12-15)

### Feeds

- New feeds `hl-mbo-hip4` and `hl-tob-hip4` carry HIP-4 outcome markets (channel 3, coins `#N`), at
  `wss://turbo-<metro>.getoptimum.io/hl-mbo-hip4` and `/hl-tob-hip4`. MBO keeps each outcome side's own book; TOB
  quotes the merged book. See docs/wire-format.md section 5.
  The HIP-4 feeds are in early access and not generally available; ask your Optimum contact for access.

### `client` package

- `Options.Replay` adds `?replay=1` to the feed URL: the relay first sends the feed's recent messages. Frames
  already delivered, in this session or before a reconnect, are dropped and counted in `Stats.Late`.

### `hlfeed` CLI

- `-feed` accepts `mbo-hip4` and `tob-hip4`.
- `-replay` (on by default) asks the relay for the feed's recent messages on every connect, so instruments
  and books are ready at once instead of after up to 30 s and 15 s, and a reconnect's gap is filled.
- `-mode channels` prints typed JSON messages (`l4BookSnapshot`, `l4BookUpdates`, `trades`, `l2Book`, `bbo`),
  chosen with `-channels`. docs/channels.md describes them.

## 0.2.0 (2026-12-03)

### Feeds

- New feeds `hl-mbo-xyz` and `hl-tob-xyz` carry trade.xyz perpetuals (channel 2), at
  `wss://turbo-<metro>.getoptimum.io/hl-mbo-xyz` and `/hl-tob-xyz`. Frames, magics, channel IDs and Sequence
  Numbers are unchanged.
- From 2026-12-03 `hl-mbo` and `hl-tob` carry Hyperliquid perpetuals (channel 1) only. Subscribe to the `-xyz`
  feeds for trade.xyz; 0.1.x clients reading `hl-mbo` or `hl-tob` no longer receive it.
- Keys can be limited to a region: Americas (`cmh`, `iad`), Tokyo (`nrt`) or Global. A key used outside its
  region is refused with the same HTTP 401 as an unknown key. Global keys work at every metro, including `lhr`,
  where a region-locked key must include London; `lhr` is not generally available.

### `hlfeed` CLI

- `-feed` accepts `mbo-xyz` and `tob-xyz`, and a comma-separated list such as `mbo,mbo-xyz`. Each feed gets its
  own connection with the same key and metro, and all of them print to one stream; a frame that two feeds both
  carry prints once.
- `-mode book` works with `mbo-xyz`, and with any list of MBO feeds.
- The frame magic follows the feed's kind, so `tob-xyz` is decoded as top of book.
- When a feed refuses the key, `hlfeed` exits naming that feed, e.g. `feed mbo-xyz (wss://...): ...`.
- The logs end with one `stopped` line per feed, which adds `duplicate_frames`, and a `printed` line with
  `malformed_frames`.

### `client` package

- `Endpoint` accepts `mbo-xyz` and `tob-xyz`. `IsTOB(feed)` reports whether a feed sends TOB frames.
- `SubscribeAll(ctx, opts...)` runs one `Subscribe` per feed. Their `OnFrame`s never run at the same time, a
  frame another feed already delivered (same magic, channel, port and Sequence Number, within a session) is
  dropped and counted in the new `Stats.Duplicates`, and the first feed to fail stops the rest and is
  returned as a `*FeedError` holding its URL.
- `ErrKeyRejected` now says the key may also be invalid in this metro's region. `Dial` adds which region a
  region-locked key must include at that metro (Global keys work everywhere) and the metros of the other
  regions; `errors.Is(err, ErrKeyRejected)` still holds.

## 0.1.1 (2026-12-01)

### Licensing

- `NOTICE` now carries the upstream copyright line, "Copyright 2025 DoubleZero Foundation", for both Apache 2.0
  projects it draws on (`malbeclabs/edge-feed-spec` and `malbeclabs/edge-multicast-ref`).
- The copyright holder in `LICENSE` and `NOTICE` is now Spice Solutions Inc.

No code changes. Upgrading from 0.1.0 changes nothing at run time.

## 0.1.0 (2026-11-30)

First release: a Go client library and the `hlfeed` command-line tool for the Hyperliquid market-by-order (`hl-mbo`)
and top-of-book (`hl-tob`) feeds.

### Endpoints

- `wss://turbo-<metro>.getoptimum.io/hl-mbo` and `/hl-tob`, for the metros `nrt` (Tokyo), `iad` (Washington, D.C.)
  and `cmh` (Columbus, Ohio).

### `hlfeed` CLI

- Prints JSON lines to stdout, logs to stderr. Every object has a `type` ([docs/json.md](docs/json.md)).
- `-feed mbo|tob` (default `mbo`), `-metro` and `-key-file` (both required).
- `-mode events` (default) prints every decoded message. Snapshot frames are skipped in this mode.
- `-mode book` (MBO only) prints rebuilt order books at the end of each block, with `-depth` price levels per side
  (default 10) and `-symbols` to choose instruments (e.g. `BTC,ETH`, default all).
- Book mode prints `status` lines as books become ready, resync after lost data, or reset.
- Prices and quantities are printed as exact decimal strings.
- A message that fails to decode is counted as malformed and skipped. `-h` exits 0; a stray positional argument is
  an error.

### `client` package

- `Endpoint(metro, feed)` builds a feed URL. `ReadKeyFile(path)` reads a key from a file, so it need not be passed
  on the command line.
- `Dial` authenticates with the WebSocket subprotocol `bearer.<key>` and checks that the server echoes it. It
  always offers permessage-deflate with no context takeover, which the feeds require.
- `Subscribe` passes frames to `OnFrame` with their port, and reconnects with exponential backoff (`MinBackoff`
  250ms, `MaxBackoff` 10s). A connection counts as stable from when it connected, so dials that hang until their
  timeout do not reset the backoff.
- Reconnects after `IdleTimeout` (default 5s) without a message. The timer restarts after `OnFrame` returns, so a
  slow consumer is not mistaken for a silent connection.
- Frames reach `OnFrame` at most once each, in Sequence Number order per channel and port:
  - A frame that overtook an earlier one waits up to `ReorderWait` (default 2ms) from its own arrival. Reads run on
    their own goroutine, so a gap is given up on time even when no further message arrives.
  - Duplicates, frames from a gap that was given up, and frames of an earlier session are dropped and counted in
    `Stats.Late`.
  - A new Reset Count releases the old session's held frames on every port of the channel first. After it, every
    line restarts at Sequence Number 0.
  - A text message (the server's lag notice) releases held frames and restarts every line.
  - A negative `ReorderWait` turns all of this off.
- Held frames are copied, so they do not pin whole messages in memory.
- `Stats` counts messages, frames, malformed messages, notices, late frames and reconnects, and is safe to read
  while `Subscribe` runs.
- Errors that retrying cannot fix end `Subscribe`: `ErrCompressionRequired` (HTTP 400), `ErrKeyRejected` (HTTP 401
  or 403), `ErrNotSelected` (a proxy stripped the subprotocol) and `ErrInvalidKey` (an empty key, or one that is not
  an HTTP token). So do an error from `OnFrame` and the end of the context.

### `wire` package

- `SplitContainer` splits a WebSocket message into frames with their ports, and rejects the whole message if a
  length runs past its end.
- `ParseFrame` (MBO) and `ParseFrameAs` (TOB) parse the frame header. `NextMessage` walks the messages in a frame
  body, and skips unknown types by their length.
- A decoder for every message type the feeds send: order add, cancel and execute, trade, liquidation, quote,
  heartbeat, batch boundary, instrument definition, instrument reset, manifest summary, snapshot begin, order and
  end, and end of session. `Decode` picks the right one.
- `Scale` turns a price or quantity into an exact decimal string using the instrument's exponent, for every
  exponent from -128 to 127.
- `Straggler` tells a late frame of an earlier session from the start of a new one by its Send Timestamp, with no
  clock needed.
- A message shorter than its type's layout reports `ErrMessageLength`.

### `book` package

- `New(listener)` rebuilds order books from snapshots and deltas, following the book-building rules in
  [docs/wire-format.md](docs/wire-format.md#7-building-order-books-mbo).
- The `Listener` hears definitions, books becoming ready, books cleared after a gap, reset or failed snapshot, each
  applied change, trades, and batch boundaries. Read books in `Boundary`, at the end of each block.
- A re-bootstrap from a newer snapshot drops the orders it cleared. A channel reset keeps instrument definitions,
  so books return without waiting for the reference data cycle.
- `Instrument.Levels(depth)` aggregates an instrument's orders into price levels.
- `Frame` and `Apply` reject an invalid port (`ErrPort`) instead of panicking.

### Documentation

- `README.md`: endpoints, keys, quickstarts for the CLI and Go, and troubleshooting.
- `docs/wire-format.md`: everything needed to decode the feeds and rebuild books in any language.
- `docs/json.md`: every line `hlfeed` prints.

### Build and licensing

- Go 1.27.3. One dependency: `github.com/coder/websocket` v1.8.15 (ISC).
- MIT licensed, with the Apache 2.0 material listed in `NOTICE` and third-party licenses in
  `THIRD_PARTY_NOTICES`.
- CI runs tests, race tests, lint, build, and a `go-licenses` check that allows only Apache-2.0, MIT, BSD and ISC
  dependencies. Fuzz targets cover frame parsing and container splitting.
