<!-- Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
     Modified: renamed, reduced to what these feeds send, reworded. -->

# Wire format

This document describes everything needed to decode the Hyperliquid feeds and rebuild order books, in any
language. The Go packages in this repository (`wire`, `book`) implement it.

There are six feeds, an MBO and a TOB feed for each channel (section 5):

| Feed | Path | Channel | Frame magic | Ports | Content |
|---|---|---|---|---|---|
| Market by order (MBO) | `/hl-mbo` | 1 | `0x4444` | mktdata, refdata, snapshot | every order add, cancel and execution, trades, book snapshots |
| Market by order (MBO) | `/hl-mbo-xyz` | 2 | `0x4444` | mktdata, refdata, snapshot | the same |
| Top of book (TOB) | `/hl-tob` | 1 | `0x445A` | mktdata, refdata | best bid and offer per instrument, trades |
| Top of book (TOB) | `/hl-tob-xyz` | 2 | `0x445A` | mktdata, refdata | the same |
| Market by order (MBO) | `/hl-mbo-hip4` | 3 | `0x4444` | mktdata, refdata, snapshot | the same, per HIP-4 outcome side |
| Top of book (TOB) | `/hl-tob-hip4` | 3 | `0x445A` | mktdata, refdata | the merged best bid and offer per outcome side, trades |

The HIP-4 feeds come with the trade.xyz (HIP-3) feeds: a key that carries `/hl-mbo-xyz` also carries `/hl-mbo-hip4`, and
one that carries `/hl-tob-xyz` also carries `/hl-tob-hip4`, on the same terms. Each is its own connection with
its own limit.

**Channel 2 moved.** Until 2026-12-03 `/hl-mbo` and `/hl-tob` also carried channel 2; they now carry channel 1
only. The frames on the `-xyz` paths are the same as they were there, Sequence Numbers included, so a client that
reads both should still merge them by dropping a frame at or below the last Sequence Number delivered for its
(frame magic, channel, port), as section 6 does for one connection.

All integers are little-endian. Every message has a fixed layout. Signed fields are two's complement.

## 1. Websocket messages and the container

Connect with a websocket to `wss://turbo-<metro>.getoptimum.io/<feed>`, for example
`wss://turbo-nrt.getoptimum.io/hl-mbo-xyz`, where `<metro>` is `nrt`, `iad` or `cmh` (`lhr` also exists
but is not generally available; Global keys work there, and a region-locked key must include London). Each
feed is its own connection; one key can be enabled for several.

- **Authentication:** offer the subprotocol `bearer.<key>` (`Sec-WebSocket-Protocol`). The server echoes it on
  success. A missing or unknown key, one not enabled for this feed, or one limited to a region that does not
  include this metro (Americas: `cmh`, `iad`; Tokyo: `nrt`) fails the handshake with HTTP 401 or 403. The
  response does not say which.
- **Compression:** offer permessage-deflate (RFC 7692) with `client_no_context_takeover` and
  `server_no_context_takeover`. Each message is compressed on its own. A server that requires compression
  answers a client that does not offer it with HTTP 400.
- **Messages:** every data message is binary. Its size is at most about 60 KB, so allow at least 1 MiB. A text
  message is a JSON notice (`{"type":"lag",…}`) that the server skipped a client that fell behind; the frames
  it skipped are lost.

Each websocket message is a container of one or more frames:

```
repeat until the end of the message:
  u8   port     0 = mktdata, 1 = refdata, 2 = snapshot
  u16  length   length of the frame that follows, 24 to 1232
  [length]      one frame (section 2), its header included
```

Validate the whole message before using any frame. If a length is outside 24..1232, runs past the end of
the message, or a port is above 2, discard the whole message.

The ports are independent streams, each with its own sequence numbers:

| Port | Value | Carries |
|---|---|---|
| mktdata | 0 | order events, trades, quotes, batch boundaries, instrument resets, heartbeats |
| refdata | 1 | instrument definitions and the manifest summary |
| snapshot | 2 | order book snapshots (MBO only) |

## 2. Frame

A frame is a 24-byte header followed by `Message Count` messages.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 0 | 2 | u16 | Magic | `0x4444` MBO, `0x445A` TOB (bytes `44 44` and `5A 44`) |
| 2 | 1 | u8 | Schema Version | 3 |
| 3 | 1 | u8 | Channel ID | section 5 |
| 4 | 8 | u64 | Sequence Number | per channel and port, section 6 |
| 12 | 8 | u64 | Send Timestamp | ns since the Unix epoch |
| 20 | 1 | u8 | Message Count | 1 to 255 |
| 21 | 1 | u8 | Reset Count | section 6 |
| 22 | 2 | u16 | Frame Length | whole frame in bytes, header included, at most 1232 |

Reject a frame whose magic is not the feed's, whose Schema Version is not 3, or whose Frame Length differs
from the container length.

## 3. Messages

Every message opens with a 4-byte header:

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 0 | 1 | u8 | Message Type | section 3.1 |
| 1 | 1 | u8 | Message Length | whole message in bytes, header included |
| 2 | 2 | u16 | Flags | bit 0: snapshot, set on every message on the snapshot port; other bits reserved |

Walk a frame by Message Length, not by the layouts below:

- Skip a message whose type you do not know.
- A message may be longer than its layout, because later revisions may append fields. Read the fields you
  know and ignore the rest.
- A Message Length below 4, or one that runs past the end of the frame, makes the rest of the frame
  unreadable. A Message Length shorter than the type's layout makes that message unreadable.

Reserved bytes are 0 and must be ignored. Text fields (`char[N]`) are UTF-8, padded with NUL bytes; the text
ends at the first NUL. Timestamps are ns since the Unix epoch.

### 3.1 Message types

| Type | Name | Length | Feed | Port |
|---|---|---|---|---|
| `0x01` | Heartbeat | 16 | both | mktdata |
| `0x02` | InstrumentDefinition | 130 | both | refdata |
| `0x03` | Quote | 60 | TOB | mktdata |
| `0x04` | Trade | 52 | both | mktdata |
| `0x06` | EndOfSession | 12 | both | mktdata |
| `0x07` | ManifestSummary | 24 | both | refdata |
| `0x08` | Liquidation | 48 | both | mktdata (not sent today) |
| `0x10` | OrderAdd | 52 | MBO | mktdata |
| `0x11` | OrderCancel | 32 | MBO | mktdata |
| `0x12` | OrderExecute | 56 | MBO | mktdata |
| `0x13` | BatchBoundary | 16 | MBO | mktdata |
| `0x14` | InstrumentReset | 28 | MBO | mktdata |
| `0x20` | SnapshotBegin | 36 | MBO | snapshot |
| `0x21` | SnapshotOrder | 44 | MBO | snapshot |
| `0x22` | SnapshotEnd | 20 | MBO | snapshot |

### 3.2 Prices and quantities

Prices and quantities are integers scaled by the instrument's exponents: the real price is
`Price * 10^Price Exponent` and the real quantity is `Quantity * 10^Qty Exponent`. With Price Exponent -1,
a Price of `970005` is 97000.5. Read the exponents from the instrument's InstrumentDefinition.

### 3.3 Layouts

Offsets include the 4-byte header.

**Heartbeat (`0x01`, 16 bytes).** Sent on mktdata after 1 s without another frame.

| Offset | Size | Type | Field |
|---|---|---|---|
| 4 | 1 | u8 | Channel ID |
| 5 | 3 | | reserved |
| 8 | 8 | u64 | Timestamp |

**InstrumentDefinition (`0x02`, 130 bytes).** Maps an Instrument ID to its symbol and scaling.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | section 5 |
| 10 | 64 | char[64] | Symbol | Hyperliquid coin name, e.g. `BTC`, `xyz:TSLA` |
| 74 | 8 | char[8] | Leg 1 | base, e.g. `BTC`, `TSLA` |
| 82 | 8 | char[8] | Leg 2 | quote, `USDC` |
| 90 | 1 | u8 | Asset Class | 0 unknown, 1 crypto spot, 5 perpetual future, 6 dated future |
| 91 | 1 | i8 | Price Exponent | |
| 92 | 1 | i8 | Qty Exponent | |
| 93 | 1 | u8 | Market Model | 0 unknown, 1 order book, 2 AMM |
| 94 | 8 | i64 | Tick Size | in price units |
| 102 | 8 | u64 | Lot Size | in quantity units |
| 110 | 8 | u64 | Contract Value | 0 when not applicable |
| 118 | 8 | u64 | Expiry | ns since the epoch, 0 for none |
| 126 | 1 | u8 | Settle Type | 0 not applicable, 1 cash |
| 127 | 1 | u8 | Price Bound | 0 unbounded, 1 between 0 and 1, 2 non-negative |
| 128 | 2 | u16 | Manifest Seq | the manifest this definition belongs to |

**Quote (`0x03`, 60 bytes, TOB).** The full best bid and offer of one instrument.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | |
| 10 | 1 | u8 | Update Flags | bit 0 bid updated, bit 1 ask updated, bit 2 bid gone, bit 3 ask gone |
| 11 | 1 | | reserved | |
| 12 | 8 | u64 | Source Timestamp | block time |
| 20 | 8 | i64 | Bid Price | 0 when the bid is gone |
| 28 | 8 | u64 | Bid Quantity | 0 when the bid is gone |
| 36 | 8 | i64 | Ask Price | 0 when the ask is gone |
| 44 | 8 | u64 | Ask Quantity | 0 when the ask is gone |
| 52 | 2 | u16 | Bid Source Count | orders at the best bid |
| 54 | 2 | u16 | Ask Source Count | orders at the best ask |
| 56 | 4 | u32 | Venue Update ID | 0, not provided by the venue |

A side with its gone bit set is empty. Otherwise its updated bit is set and its price and quantity are
current.

**Trade (`0x04`, 52 bytes).** One trade, from the taker's side.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | |
| 10 | 1 | u8 | Aggressor Side | 0 unknown, 1 buy, 2 sell |
| 11 | 1 | u8 | Trade Flags | reserved, 0 |
| 12 | 8 | u64 | Source Timestamp | |
| 20 | 8 | i64 | Trade Price | |
| 28 | 8 | u64 | Trade Quantity | |
| 36 | 8 | u64 | Trade ID | Hyperliquid `tid` |
| 44 | 8 | u64 | Cumulative Volume | 0, not provided |

**EndOfSession (`0x06`, 12 bytes).** No more data on this channel until the Reset Count changes.

| Offset | Size | Type | Field |
|---|---|---|---|
| 4 | 8 | u64 | Timestamp |

**ManifestSummary (`0x07`, 24 bytes).** Sent on refdata every second.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 1 | u8 | Channel ID | |
| 5 | 1 | u8 | Valid | 1 valid, 0 not yet known or shutting down |
| 6 | 2 | | reserved | |
| 8 | 2 | u16 | Manifest Seq | changes when the instrument set changes |
| 10 | 2 | | reserved | |
| 12 | 4 | u32 | Instrument Count | |
| 16 | 8 | u64 | Timestamp | |

**Liquidation (`0x08`, 48 bytes).** Annotates the Trade with the same Trade ID in the same frame. Not sent
today; liquidations appear as ordinary trades.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | |
| 10 | 1 | u8 | Liquidation Flags | bit 0 short side, bit 1 auto-deleveraging |
| 11 | 1 | u8 | Method | 0 market, 1 backstop, 255 unknown |
| 12 | 8 | u64 | Trade ID | |
| 20 | 8 | i64 | Mark Price | |
| 28 | 20 | bytes | Liquidated User | address |

**OrderAdd (`0x10`, 52 bytes).** A new resting order.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | |
| 10 | 1 | u8 | Side | 0 bid, 1 ask |
| 11 | 1 | u8 | Order Flags | bit 0 post-only, 1 reduce-only, 2 hidden, 3 stop (triggered), 4 TWAP child |
| 12 | 4 | u32 | Per-Instrument Seq | section 6 |
| 16 | 8 | u64 | Order ID | Hyperliquid `oid` |
| 24 | 8 | u64 | Enter Timestamp | |
| 32 | 8 | i64 | Price | |
| 40 | 8 | u64 | Quantity | |
| 48 | 4 | | reserved | |

**OrderCancel (`0x11`, 32 bytes).** A resting order left the book without (further) execution.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | |
| 10 | 1 | u8 | Reason | 0 unknown, 1 user, 2 venue expiry, 3 self-trade, 4 margin, 5 risk limit, 6 sibling filled, 255 other |
| 11 | 1 | | reserved | |
| 12 | 4 | u32 | Per-Instrument Seq | |
| 16 | 8 | u64 | Order ID | |
| 24 | 8 | u64 | Timestamp | |

**OrderExecute (`0x12`, 56 bytes).** A resting order traded.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 2 | u16 | Source ID | |
| 10 | 1 | u8 | Aggressor Side | 0 unknown, 1 buy, 2 sell |
| 11 | 1 | u8 | Exec Flags | bit 0 full fill (the order is gone), bit 1 self-match |
| 12 | 4 | u32 | Per-Instrument Seq | |
| 16 | 8 | u64 | Order ID | the resting order |
| 24 | 8 | u64 | Trade ID | 0 when unknown |
| 32 | 8 | u64 | Timestamp | |
| 40 | 8 | i64 | Exec Price | |
| 48 | 8 | u64 | Exec Quantity | |

**BatchBoundary (`0x13`, 16 bytes).** Closes one Hyperliquid block on a channel. The channel's books are
consistent after it.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Batch ID | block height, low 32 bits |
| 8 | 8 | u64 | Batch Time | block time |

**InstrumentReset (`0x14`, 28 bytes).** Discard the instrument's book; rebuild it from a snapshot anchored at
or after New Anchor Seq.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 1 | u8 | Reason | 0 unspecified, 1 publisher inconsistency, 2 venue resync, 3 upstream gap, 255 other |
| 9 | 3 | | reserved | |
| 12 | 8 | u64 | New Anchor Seq | a mktdata Sequence Number |
| 20 | 8 | u64 | Timestamp | |

**SnapshotBegin (`0x20`, 36 bytes).** Opens one instrument's snapshot.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Instrument ID | |
| 8 | 8 | u64 | Anchor Seq | the last mktdata frame whose deltas the snapshot includes |
| 16 | 4 | u32 | Total Orders | SnapshotOrder messages that follow |
| 20 | 4 | u32 | Snapshot ID | |
| 24 | 4 | u32 | Last Instrument Seq | Per-Instrument Seq of the last delta included |
| 28 | 8 | u64 | Timestamp | |

**SnapshotOrder (`0x21`, 44 bytes).** One resting order of the open snapshot.

| Offset | Size | Type | Field | Notes |
|---|---|---|---|---|
| 4 | 4 | u32 | Snapshot ID | |
| 8 | 8 | u64 | Order ID | |
| 16 | 1 | u8 | Side | 0 bid, 1 ask |
| 17 | 1 | u8 | Order Flags | as OrderAdd |
| 18 | 2 | | reserved | |
| 20 | 8 | u64 | Enter Timestamp | |
| 28 | 8 | i64 | Price | |
| 36 | 8 | u64 | Quantity | |

**SnapshotEnd (`0x22`, 20 bytes).** Closes the snapshot.

| Offset | Size | Type | Field |
|---|---|---|---|
| 4 | 4 | u32 | Instrument ID |
| 8 | 8 | u64 | Anchor Seq |
| 16 | 4 | u32 | Snapshot ID |

## 4. What each feed sends

- **Blocks.** Each Hyperliquid block becomes the channel's order events in venue order, then a
  BatchBoundary. A block's mktdata frames usually arrive in one websocket message.
- **Trades (MBO).** A Trade comes just before the first OrderExecute of the same Trade ID. Each maker fill is
  an OrderExecute with the maker's Order ID.
- **Size changes.** The format has no modify message, so an order whose size changes without a fill is sent
  as OrderCancel (reason 0) followed by OrderAdd with the same Order ID and the new size.
- **Refdata.** InstrumentDefinitions for every instrument are spread over each 30-second cycle. Until an
  instrument's definition arrives, its symbol and exponents are unknown. A ManifestSummary goes out every
  second.
- **Snapshots (MBO).** Each channel snapshots one instrument at a time, cycling through all of them about
  every 15 seconds. An empty book is a SnapshotBegin with Total Orders 0 followed by SnapshotEnd.
- **Quotes (TOB).** After each block, one Quote per instrument whose best bid or offer changed. Every
  instrument's Quote is also re-sent about every 15 seconds, so a new subscriber fills in.
- **Heartbeats.** On mktdata after 1 s without a frame.

## 5. Channels and instruments

| Channel ID | Source ID | Instruments |
|---|---|---|
| 1 | 1 | Hyperliquid perpetuals (`BTC`, `ETH`, ...), on `/hl-mbo` and `/hl-tob` |
| 2 | 7 | trade.xyz perpetuals (`xyz:TSLA`, ...), on `/hl-mbo-xyz` and `/hl-tob-xyz` |
| 3 | 1 | HIP-4 outcome sides (`#653240`, ...), on `/hl-mbo-hip4` and `/hl-tob-hip4` |

The Instrument ID is the coin's index in its dex's `universe` array from Hyperliquid's `meta` info request
(for channel 1, Hyperliquid's asset index; for channel 2, the index within the `xyz` dex). On channel 3 it is
the side's encoding `10 x outcome + side`, the `N` of the coin `#N` (side 0 is usually Yes); outcomes come and go
every few minutes, so instruments join and leave the channel often. An Instrument ID never changes meaning
within a channel.

**Channel 3 (HIP-4).** Each outcome trades as two coins, and MBO carries each one's own resting orders at its own
prices. Hyperliquid matches them as one book: a buy of one side at `p` crosses a buy of the other at `1 - p`.
Such a match is an `OrderExecute` and `Trade` on the resting side and a `Trade` on the other side at its own price.
The TOB feed quotes that merged book, so a side's best bid is the better of its own best bid and the other
side's best ask at `1 - p`. Definitions have Asset Class Crypto Spot, Price Bound 0..1, Price Exponent -8,
Qty Exponent 0 (whole shares), Leg2 the quote token, and Expiry when the market states one. At settlement every
resting order is cancelled with reason 2 (venue expiry); settlement payouts are not trades and are not sent. Instrument IDs are only unique within a channel, so key instruments
by (Channel ID, Instrument ID).

## 6. Sequence numbers and sessions

- **Sequence Number** counts frames per (channel, port), with no holes. A frame at or below the last one seen
  is a duplicate: drop it. A frame more than one above the last one seen means frames were lost, or that it
  overtook the next one: the server forwards the first copy of each message to arrive over several paths. Hold
  such a frame for a few milliseconds (the Go client waits 2 ms) before treating the frames between as lost.
- **Reset Count** identifies a publisher session. When it changes on a channel, discard the channel's books,
  sequence numbers and open snapshots and start over; instrument definitions stay valid. Sequence Numbers
  restart at 0. A frame of another Reset Count whose Send Timestamp is up to one second before the first frame
  you saw of the current one is a straggler of an earlier session: drop it.
- **Per-Instrument Seq** counts the book events (OrderAdd, OrderCancel, OrderExecute) of one instrument,
  across frames, with no holes. Snapshots and InstrumentResets do not reset it. It never wraps: the publisher
  starts a new Reset Count first.
- **Order IDs** are unique per instrument within a Reset Count, except that a size change re-adds the same
  Order ID (section 4).

## 7. Building order books (MBO)

Keep one book per (channel, instrument), with a state: awaiting snapshot, building snapshot, ready, or gap.
The rules below are what the `book` package does.

**Deltas.** For each OrderAdd, OrderCancel and OrderExecute on mktdata:

1. If the instrument is not ready, buffer the delta with its frame Sequence Number.
2. If it is ready: a Per-Instrument Seq at or below the last applied one is a duplicate; ignore it. Exactly one
   above: apply it. More than one above: an event was lost; clear the book, mark it as in a gap, and buffer the
   delta until a snapshot.
3. Applying: OrderAdd inserts the order. OrderCancel removes it. OrderExecute reduces its quantity by Exec
   Quantity, and removes it when the full-fill flag is set or nothing remains. An event for an unknown Order ID
   changes nothing.

**Snapshots.** A snapshot is a SnapshotBegin, Total Orders SnapshotOrders with its Snapshot ID, and a
SnapshotEnd, on the snapshot port. Snapshots of different instruments never interleave within a channel.

1. Discard the snapshot if a SnapshotBegin for another instrument arrives while it is open, if a snapshot-port
   frame was lost while it was open, or if at SnapshotEnd the Snapshot ID or Anchor Seq differ from the
   SnapshotBegin or the number of orders received differs from Total Orders.
2. Ignore a snapshot anchored below the instrument's minimum anchor (see the next list).
3. A ready instrument ignores a snapshot unless the snapshot's Last Instrument Seq is above the last
   Per-Instrument Seq applied (it missed an event) and its Anchor Seq is not above the last mktdata frame
   received.
4. On a valid SnapshotEnd: the book is exactly the snapshot's orders, and the last applied Per-Instrument Seq
   is its Last Instrument Seq. Replay the buffered deltas whose frame Sequence Number is above Anchor Seq and
   whose Per-Instrument Seq is above Last Instrument Seq, in order. They must be consecutive: on a hole, go back
   to awaiting a snapshot and keep the deltas from the hole on. Otherwise the instrument is ready.

**Losses and resets.** The minimum anchor of an instrument is the lowest Anchor Seq a snapshot may have and
still be trusted.

1. **Lost mktdata frames.** When mktdata frame S arrives after a hole, every instrument on the channel can be
   wrong (the lost frames might hold an InstrumentReset or the last event of a quiet instrument). Clear every
   book and wait for snapshots anchored at S - 1 or later. A snapshot already open with such an anchor can
   still complete.
2. **First frame.** If the first mktdata frame received has Sequence Number S > 0, earlier frames were never
   received: snapshots anchored below S - 1 cannot be trusted.
3. **Unreadable messages.** A book event or InstrumentReset that cannot be read, or a mktdata frame whose
   messages cannot be walked, counts as lost data from that frame: wait for snapshots anchored at that frame's
   Sequence Number or later.
4. **InstrumentReset.** Clear the instrument's book and wait for a snapshot anchored at New Anchor Seq or later;
   drop buffered deltas at or below it. A ready instrument whose snapshot was anchored at or after New Anchor
   Seq ignores the reset.
5. **Reset Count change.** Discard the whole channel (section 6).

Buffer deltas while waiting for a snapshot; a 15-second snapshot cycle bounds how many you need. The `book`
package keeps at most 65,536 per instrument and drops the oldest half when full.

**Consistency.** A book is consistent with the venue after each BatchBoundary. Read books there, not
mid-block.
