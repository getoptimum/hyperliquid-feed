# hlfeed JSON output

`hlfeed` writes one JSON object per line to stdout. Logs go to stderr. Every object has a `type`.

## Conventions

- `channel` is 1 for Hyperliquid perpetuals (feeds `mbo`, `tob`), 2 for trade.xyz perpetuals (feeds
  `mbo-xyz`, `tob-xyz`) and 3 for HIP-4 outcome markets (feeds `mbo-hip4`, `tob-hip4`, symbols `#N`). With
  several `-feed`s, every feed prints to the same stream and `channel` tells them apart; a frame two feeds both
  carry prints once. On channels 1 and 2 `instrument_id` is the coin's index in its dex's `meta` universe; on
  channel 3 it is `10 x outcome + side`, the `N` of `#N`. Key instruments by (`channel`, `instrument_id`) or by
  `symbol`.
- Prices and quantities are exact decimal strings (`"97000.5"`), with as many decimals as the instrument's
  exponent. Parse them as decimals, not floats, if exactness matters.
- `ts` is ns since the Unix epoch. `order_id` and `trade_id` are unsigned 64-bit integers, and `trade_id` can
  exceed 2^53. Parse them with a JSON reader that keeps 64-bit integers (Go, Python, jq 1.7 and later do;
  in JavaScript use a BigInt-aware parser).
- Messages for an instrument are printed only once its definition has arrived, because the symbol and
  decimals come from the definition. With `-replay` (the default) the relay sends recent definitions on
  connect; with `-replay=false` it takes up to 30 seconds. In events mode the replayed messages are printed
  too, so the first lines after connecting can be up to about 35 seconds old (see their `ts`).
- `-symbols BTC,ETH` keeps only those symbols. `block` and channel-wide `status` lines are always printed.

## Events mode (default)

MBO feeds (`mbo`, `mbo-xyz`) print `instrument`, `add`, `cancel`, `execute`, `trade`, `reset` and `block`. TOB
feeds (`tob`, `tob-xyz`) print `instrument`, `quote` and `trade`. Snapshots and heartbeats are not printed.

**instrument**: a new or changed instrument definition.

```json
{"type":"instrument","channel":1,"symbol":"BTC","instrument_id":0,"leg1":"BTC","leg2":"USDC","price_exponent":-1,"qty_exponent":-5,"tick_size":"0.1","lot_size":"0.00001"}
```

**add**: a new resting order. `seq` is the instrument's event sequence number. `side` is `bid` or `ask`
(`unknown` for a value this client does not know). `flags` is a bit set: 1 post-only, 2 reduce-only, 4
hidden, 8 stop (triggered), 16 TWAP child.

```json
{"type":"add","channel":1,"symbol":"BTC","instrument_id":0,"seq":401273654,"order_id":615944561429,"side":"bid","price":"59299.0","qty":"0.00373","flags":1,"ts":1795589297514000000}
```

**cancel**: a resting order left the book. `reason`: 0 unknown, 1 user, 2 venue expiry, 3 self-trade, 4
margin, 5 risk limit, 6 sibling filled, 255 other. A size change without a fill is a `cancel` (reason 0) then
an `add` with the same `order_id`.

```json
{"type":"cancel","channel":1,"symbol":"BTC","instrument_id":0,"seq":401273655,"order_id":615944561429,"reason":1,"ts":1795589297602000000}
```

**execute**: a resting order traded. `order_id` is the maker's order; `full_fill` means it is gone.
`aggressor` is `buy`, `sell` or `unknown`.

```json
{"type":"execute","channel":1,"symbol":"BTC","instrument_id":0,"seq":401273656,"order_id":615944561436,"trade_id":889911223344556,"price":"59204.0","qty":"0.01000","aggressor":"sell","full_fill":false,"ts":1795589297700000000}
```

**trade**: one trade, from the taker's side. On MBO it comes just before the first `execute` with the same
`trade_id`.

```json
{"type":"trade","channel":2,"symbol":"xyz:ICE","instrument_id":140,"trade_id":65194341614622,"price":"173.5200","qty":"0.06","aggressor":"buy","ts":1795589291012000000}
```

**reset**: the publisher discarded this instrument's book; book builders must wait for a new snapshot.
`reason`: 0 unspecified, 1 publisher inconsistency, 2 venue resync, 3 upstream gap, 255 other.

```json
{"type":"reset","channel":1,"symbol":"BTC","instrument_id":0,"reason":1,"ts":1795589297800000000}
```

**block**: the end of a Hyperliquid block on a channel. `block` is the block height's low 32 bits, `ts` the
block time.

```json
{"type":"block","channel":1,"block":1233961070,"ts":1795589288593420228}
```

**quote** (TOB): the best bid and offer after a block. `orders` is the number of orders at the level. An empty
side is `null`.

```json
{"type":"quote","channel":1,"symbol":"BTC","instrument_id":0,"bid":{"price":"59194.0","qty":"6.58569","orders":29},"ask":{"price":"59195.0","qty":"3.54966","orders":16},"ts":1795589359601000000}
```

## Book mode (`-mode book`, MBO feeds only)

`hlfeed` rebuilds every order book from snapshots and deltas (see [wire-format.md](wire-format.md),
section 7). After each block it prints the top `-depth` levels of every instrument that changed and is ready.
A book becomes ready after its first snapshot and its definition: at once with `-replay` (the default), or up
to about 15 and 30 seconds after connecting with `-replay=false`.

**book**: levels best first; `block` and `ts` identify the block the book is consistent with.

```json
{"type":"book","channel":1,"symbol":"BTC","instrument_id":0,"block":1233962072,"ts":1795589359601000000,"bids":[{"price":"59194.0","qty":"6.58569","orders":29}],"asks":[{"price":"59195.0","qty":"3.54966","orders":16}]}
```

**status**: a book became trustworthy (`ready`) or stopped being so (`resync`: data was lost or the publisher
reset the instrument; it is ready again after its next snapshot). `channel_reset` means the publisher started
a new session on the channel and every book on it is rebuilt.

```json
{"type":"status","channel":1,"symbol":"BTC","instrument_id":0,"status":"resync"}
{"type":"status","channel":1,"status":"channel_reset"}
```
