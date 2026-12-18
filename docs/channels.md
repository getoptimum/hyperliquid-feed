# hlfeed channels mode

`hlfeed -mode channels` prints the feeds as typed JSON messages, one per line: `l4BookSnapshot`,
`l4BookUpdates`, `trades`, `l2Book` and `bbo`, the channel shape common to websocket market data APIs. It works
with every feed, and suits the HIP-4 feeds (`mbo-hip4`, `tob-hip4`) above all, whose coins are Hyperliquid's
`#N` names. A key that carries `hl-mbo-xyz` also carries `hl-mbo-hip4`, and one
that carries `hl-tob-xyz` also carries `hl-tob-hip4`, on the same terms.

```bash
hlfeed -feed mbo-hip4,tob-hip4 -metro cmh -key-file ~/.config/hlfeed.key -mode channels
hlfeed -feed mbo-hip4 -metro cmh -key-file ~/.config/hlfeed.key -mode channels -channels l4BookUpdates,l2Book -depth 20
```

`-channels` picks the message types, of `l4BookUpdates`, `trades`, `l2Book` and `bbo`. The default is
`l4BookUpdates,trades` for MBO feeds and `bbo,trades` for TOB feeds. `l2Book` of an MBO feed comes from its rebuilt
books with `-depth` levels per side, and so does its `bbo` when `-channels` names it. `l4BookUpdates` and `l2Book`
cover only the channels that have an MBO feed, and need at least one. `-symbols` filters by coin.

With an MBO and a TOB feed of the same market (`mbo-hip4,tob-hip4`), each message prints once: trades come from
the MBO feed and `bbo` from the TOB feed, which for HIP-4 is the merged book.

With `-replay` (the default), an MBO feed with `l4BookUpdates` selected gets every book's `l4BookSnapshot` right
after connecting, from the relay's replay of the feed's recent messages. A relay without replay ignores the
request; a book's `l4BookSnapshot` then waits for both its next snapshot (up to 15 s) and its definition
(up to 30 s). TOB feeds have no book snapshots. Replayed trades from before `hlfeed` started are not printed: the
`trades` channel carries only new ones.

## Messages

Every message has `type` and `channel` (both the message type), `seq` (counts that type's messages from 1, over
the whole process) and `cursor` (always `"0"`: there is no resume by cursor). Prices and sizes are decimal
strings as Hyperliquid prints them (`"0.25262"`, `"45.0"`); times are milliseconds. Parse fields by name.

- **l4BookSnapshot**: sent when an instrument's book becomes ready (the feed's snapshot and its definition have
  arrived), and again after every recovery. Diffs of the block that came before it are already in it.
  `data.markets[0]` holds the coin's `bids` and `asks`, best first, each order `[user, px, sz, oid]`. Apply
  `l4BookUpdates` after it.
- **l4BookUpdates**: per block that changed a book on the channel (so `height` can skip), the diffs of every coin
  that changed: `new` (`coin`, `oid`, `user`, `side` `B` or `A`, `px`, `sz`), `update` (`coin`, `oid`, `sz`, the
  size left) and `remove` (`coin`, `oid`). `data.height` is the block height and `data.timestamp` the block time.
- **l4BookRecoveryUnavailable**: the coin's book can no longer be trusted (a lost frame or a reset); drop it and
  wait for its next `l4BookSnapshot`.
- **trades**: per block (MBO) or frame (TOB), `trades[]` with `coin`, `side` (the taker's, `B` or `A`), `px`,
  `sz`, `time` and `tid`.
- **l2Book**: per block, for each coin that changed, `data.levels` `[bids, asks]` of `{px, sz, n}`.
- **bbo**: `data.bbo` `[bid, ask]`, each `{px, sz, n}` or `null` for an empty side. From a TOB feed one per Quote
  (after each block where the top changed, and every 15 s); from an MBO feed per block for each coin that changed.

## Notes

- **No users or hashes.** The feeds carry no addresses: `user` in diffs and snapshots, and `users` and `hash` in
  trades, are `null`.
- **Per-side books.** `mbo-hip4` keeps each outcome side's own orders (`#N0` and `#N1` apart). The merged view
  is the `tob-hip4` feed's `bbo`.
- **Mint and burn trades.** A trade that matches a Yes buyer with a No buyer (or two sellers) prints once on each
  side's coin, at that side's price, each with its own `tid`.
- **Output only.** The mode prints what the feeds carry; there is no subscribe protocol, `ping`/`pong` or REST.
