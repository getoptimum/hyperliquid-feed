# hyperliquid-feed

Client library and command-line tool for Optimum's Hyperliquid market data feeds.

| Feed | What you get |
|---|---|
| **Market by order** (`hl-mbo`) | every order add, cancel and execution on Hyperliquid perpetuals and trade.xyz perpetuals, trades, and periodic book snapshots, so you can rebuild full order-level books |
| **Top of book** (`hl-tob`) | the best bid and offer of every instrument after each block, and trades |

Three ways to consume them:

- `hlfeed`, a CLI that prints JSON lines: every message, or rebuilt order books.
- Go packages: `client` (connect and receive frames), `wire` (decode), `book` (rebuild books).
- Your own decoder in any language: [docs/wire-format.md](docs/wire-format.md) describes the format in full.

## Getting a key

Ask your Optimum contact for a feed key. Keep it in a file only you can read:

```bash
install -m 600 /dev/null ~/.config/hlfeed.key
$EDITOR ~/.config/hlfeed.key   # one line: the key
```

The tools here take the key by file path only, so it never appears in your shell history or process list.

## Endpoints

| Metro | MBO | TOB |
|---|---|---|
| Tokyo (`nrt`) | `wss://turbo-nrt.getoptimum.io/hl-mbo` | `wss://turbo-nrt.getoptimum.io/hl-tob` |
| Washington, D.C. (`iad`) | `wss://turbo-iad.getoptimum.io/hl-mbo` | `wss://turbo-iad.getoptimum.io/hl-tob` |
| Columbus, Ohio (`cmh`) | `wss://turbo-cmh.getoptimum.io/hl-mbo` | `wss://turbo-cmh.getoptimum.io/hl-tob` |
| London (`lhr`) | `wss://turbo-lhr.getoptimum.io/hl-mbo` | `wss://turbo-lhr.getoptimum.io/hl-tob` |

Use the metro closest to you. The key is sent as the websocket subprotocol `bearer.<key>`.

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
```

Instruments appear once their definitions arrive (up to 30 s after connecting), and books once their first
snapshot arrives (up to about 15 s). [docs/json.md](docs/json.md) describes every line.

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

## Troubleshooting

| Symptom | Cause |
|---|---|
| HTTP 400 at connect, `ErrCompressionRequired` | the client did not offer permessage-deflate |
| HTTP 401 or 403, `ErrKeyRejected` | the key is missing, mistyped or not enabled for this feed |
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
