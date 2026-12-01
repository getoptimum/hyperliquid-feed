# Changelog

This project follows [Semantic Versioning](https://semver.org/). Before 1.0.0, a minor version may change the API.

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

- `Endpoint(metro, feed)` builds a feed URL. `ReadKeyFile(path)` reads a key from a file, so it never appears in
  shell history or the process list.
- `Dial` authenticates with the WebSocket subprotocol `bearer.<key>` and checks that the server echoes it. It
  always offers permessage-deflate with no context takeover, which the feeds require.
- `Subscribe` delivers each frame to `OnFrame` with its port, and reconnects with exponential backoff (`MinBackoff`
  250ms, `MaxBackoff` 10s). A connection counts as stable from when it connected, so dials that hang until their
  timeout do not reset the backoff.
- Reconnects after `IdleTimeout` (default 5s) without a message. The timer restarts after `OnFrame` returns, so a
  slow consumer is not mistaken for a silent connection.
- Frames reach `OnFrame` once each, in Sequence Number order per channel and port:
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
