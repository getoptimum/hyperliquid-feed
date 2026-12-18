# hyperliquid-feed

Client library and command-line tool for Optimum's Hyperliquid market data feeds.

| Feed | Instruments | What you get |
|---|---|---|
| **Market by order** (`hl-mbo`) | Hyperliquid perpetuals (channel 1) | every order add, cancel and execution, trades, and periodic book snapshots, so you can rebuild full order-level books |
| **Market by order** (`hl-mbo-xyz`) | trade.xyz perpetuals (channel 2) | the same, for trade.xyz |
| **Top of book** (`hl-tob`) | Hyperliquid perpetuals (channel 1) | the best bid and offer of every instrument after each block, and trades |
| **Top of book** (`hl-tob-xyz`) | trade.xyz perpetuals (channel 2) | the same, for trade.xyz |
| **Market by order** (`hl-mbo-hip4`) | HIP-4 outcome markets (channel 3) | the same per outcome side (`#N`): each side's own book |
| **Top of book** (`hl-tob-hip4`) | HIP-4 outcome markets (channel 3) | the merged best bid and offer a taker trades against, and trades |

**The HIP-4 feeds come with the trade.xyz (HIP-3) feeds, at no extra cost.** A key that carries `hl-mbo-xyz` also carries
`hl-mbo-hip4`, and one that carries `hl-tob-xyz` also carries `hl-tob-hip4`, on the same terms.

**trade.xyz has its own feeds.** Until 2026-12-03 `hl-mbo` and `hl-tob` carried both channels; from then on they
carry channel 1 only. Subscribe to `hl-mbo-xyz` or `hl-tob-xyz` for trade.xyz. Frames, magics, channel IDs and
Sequence Numbers are the same on the new feeds. If a channel 2 frame ever arrives on both, `hlfeed` and
`client.SubscribeAll` drop the second copy by (channel, port, Sequence Number).

Three ways to consume them:

- `hlfeed`, a CLI that prints JSON lines: every message, rebuilt order books, or typed channel messages such as
  `l4BookUpdates` and `bbo` ([docs/channels.md](docs/channels.md)).
- Go packages: `client` (connect and receive frames), `wire` (decode), `book` (rebuild books).
- Your own decoder in any language: [docs/wire-format.md](docs/wire-format.md) describes the format in full.

## Getting a key

Ask your Optimum contact for a feed key. One key can be enabled for several feeds. A key may be limited to a
region: Americas (metros `cmh` and `iad`), Tokyo (`nrt`), or Global (every metro). Keep it in a file only you
can read:

```bash
install -m 600 /dev/null ~/.config/hlfeed.key
$EDITOR ~/.config/hlfeed.key   # one line: the key
```

The tools here take the key by file path only, so it never appears in your shell history or process list.

## Endpoints

Every feed is at `wss://turbo-<metro>.getoptimum.io/<feed>`, for example
`wss://turbo-cmh.getoptimum.io/hl-mbo-xyz`.

| Metro | Region | Feeds |
|---|---|---|
| Tokyo (`nrt`) | Tokyo | `hl-mbo`, `hl-tob`, `hl-mbo-xyz`, `hl-tob-xyz`, `hl-mbo-hip4`, `hl-tob-hip4` |
| Washington, D.C. (`iad`) | Americas | `hl-mbo`, `hl-tob`, `hl-mbo-xyz`, `hl-tob-xyz`, `hl-mbo-hip4`, `hl-tob-hip4` |
| Columbus, Ohio (`cmh`) | Americas | `hl-mbo`, `hl-tob`, `hl-mbo-xyz`, `hl-tob-xyz`, `hl-mbo-hip4`, `hl-tob-hip4` |

A key that carries `hl-mbo-xyz` also carries `hl-mbo-hip4`, and one that carries `hl-tob-xyz` also carries
`hl-tob-hip4`, with the same connection allowance, regions and period. Each feed is its own websocket connection
and counts against its own limit.

Use the metro closest to you that your key's region covers. A London metro (`lhr`) also exists but is not
generally available: no plan lists it. Global keys work there; a region-locked key must include London. The
key is sent as the websocket subprotocol `bearer.<key>`.

**Compression.** The feeds send every message compressed with permessage-deflate (no context takeover). A
client must offer it; one that does not is refused with HTTP 400. This client always offers it.

## Quickstart: CLI

Requires Go 1.27.3 or later.

```bash
go install github.com/getoptimum/hyperliquid-feed/cmd/hlfeed@latest

# Every MBO message as JSON
hlfeed -feed mbo -metro cmh -key-file ~/.config/hlfeed.key

# The BTC and ETH books, 10 levels per side, after every block
hlfeed -feed mbo -metro cmh -key-file ~/.config/hlfeed.key -mode book -symbols BTC,ETH -depth 10

# Best bid and offer
hlfeed -feed tob -metro cmh -key-file ~/.config/hlfeed.key

# HIP-4 outcome markets as channel messages (l4BookSnapshot, l4BookUpdates, trades, bbo)
hlfeed -feed mbo-hip4,tob-hip4 -metro cmh -key-file ~/.config/hlfeed.key -mode channels

# Hyperliquid and trade.xyz books in one stream, with one key
hlfeed -feed mbo,mbo-xyz -metro cmh -key-file ~/.config/hlfeed.key -mode book -symbols BTC,xyz:TSLA
```

`-feed` takes a comma-separated list. Each feed gets its own connection with the same key and metro, and all
of them print to one stream (`channel` tells Hyperliquid from trade.xyz). `-mode book` takes MBO feeds only.
Listing an MBO and a TOB feed of the same channel prints each trade once per feed. If a feed refuses the key,
`hlfeed` stops and names that feed.

Instruments and books are ready as soon as you connect: `hlfeed` asks the relay for the feed's recent messages
(`-replay`, on by default; the `client` package's `Options.Replay`), so it does not wait for the next definition
and snapshot cycles. With `-replay=false`, instruments appear once their definitions arrive (up to 30 s) and
books once their first snapshot arrives (up to about 15 s). [docs/json.md](docs/json.md) describes every line.

## Quickstart: Go

```go
key, err := client.ReadKeyFile(os.ExpandEnv("$HOME/.config/hlfeed.key"))
if err != nil {
	log.Fatal(err)
}
url, _ := client.Endpoint("cmh", "mbo")
books := book.New(myListener{}) // implements book.Listener
err = client.Subscribe(ctx, client.Options{
	URL: url,
	Key: key,
	OnFrame: func(port wire.Port, frame []byte) error {
		_ = books.Frame(port, frame) // a malformed frame is returned as an error and skipped
		return nil
	},
})
```

- `client.SubscribeAll(ctx, opts...)` runs one `Subscribe` per feed, never calls their `OnFrame`s at the
  same time (so they can share one `book.Books` without a lock), drops a frame another feed already delivered,
  and on a feed's error stops the rest and returns a `*client.FeedError` naming that feed's URL.
- `client.Subscribe` reconnects with backoff. It returns on a handshake or key error that retrying cannot
  fix (`ErrCompressionRequired`, `ErrKeyRejected`, `ErrNotSelected`, `ErrInvalidKey`), on an error from
  `OnFrame`, or when `ctx` ends. `frame` is only valid during the call. Frames come once each, in Sequence Number order: one that
  overtook an earlier frame waits up to `ReorderWait` (2 ms) for it.
- To decode messages yourself, use `wire.ParseFrame` (MBO) or `wire.ParseFrameAs(wire.MagicTOB, frame)`, then
  `wire.NextMessage` and the `wire.Decode*` functions. `wire.Scale` turns a price or quantity into an exact
  decimal string using the instrument's exponent.
- `book.Books` follows [the book-building rules](docs/wire-format.md#7-building-order-books-mbo) and reports
  transitions to a `book.Listener`. `Instrument.Levels(depth)` aggregates an instrument's orders into price
  levels. Read books in `Listener.Boundary`, at the end of each block.

## Benchmark (`hlfeed bench`)

Compare Optimum against the public feed from the same host (one Optimum socket at a time, so it stays within a 2-connection limit):

```bash
hlfeed bench -metro iad -feed tob -samples 200
hlfeed bench -metro nrt -feed tob,tob-xyz,rh -samples 200 -html report.html -raw raw.jsonl.gz
hlfeed bench -metro cmh -feed tob -brief
```

By default, `hlfeed bench` reads `~/.config/hlfeed.key` (override with `-key-file`). Hyperliquid feeds match trades on `tid` against `wss://api.hyperliquid.xyz/ws`; `rh` matches blocks on `sequenceNumber` against `wss://feed.mainnet.chain.robinhood.com` using Tokyo (`nrt`). `-symbol` applies to the feeds of its kind (`xyz:` symbols to the `-xyz` feeds).

Samples count trades, and the trades of one public message share its arrival time, so the report also gives the number of public messages matched. Only events first seen after both sides are live count (for `rh`, not the public relay's connect backlog). An event one side has not delivered within 10 s counts as missed by it, and the report gives each side's share of these settled events. A race ends early, and says why, if either connection fails; `hlfeed bench` exits non-zero when such a race matched nothing. Optimum arrivals are stamped when the client hands a frame over (after a goroutine handoff and container split; the bench turns off its reorder hold), public ones straight after the read, so the lead slightly understates Optimum's.

## Troubleshooting

| Symptom | Cause |
|---|---|
| HTTP 400 at connect, `ErrCompressionRequired` | the client did not offer permessage-deflate |
| HTTP 401 or 403, `ErrKeyRejected` | the key is missing, mistyped, not enabled for this feed, or not valid in this metro's region (Americas: `cmh`, `iad`; Tokyo: `nrt`). Global keys work at every metro. The server answers all of these alike; try a metro in your key's region |
| `ErrNotSelected` | something between you and the server (a proxy) stripped the subprotocol |
| `no message for 5s`, then a reconnect | the network path stalled; the feed sends something at least every second |
| `status` `resync` lines in book mode | data was lost; the book is rebuilt from the next snapshot |
| nothing printed for a symbol for 30 s | its definition has not arrived yet |

## Development

```bash
make test test-race lint build   # lint needs golangci-lint v2 (GOLANGCI_LINT=/path/to/it)
make licenses                    # fails on a dependency whose license is outside the allowed set
make fuzz FUZZTIME=30s
```

## License

MIT (see [LICENSE](LICENSE)), except the files that [NOTICE](NOTICE) lists, which also carry material under
the Apache License 2.0 ([LICENSES/Apache-2.0.txt](LICENSES/Apache-2.0.txt)). Distributions of `hlfeed`
include LICENSE, LICENSES/Apache-2.0.txt, NOTICE and [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).
