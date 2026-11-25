// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package book

import (
	"cmp"
	"slices"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

// Level is one aggregated price level.
type Level struct {
	Price  int64
	Qty    uint64
	Orders int
}

// Levels aggregates inst.Orders into price levels, best first: bids high to low, asks low to high.
// depth > 0 keeps that many levels per side.
func (inst *Instrument) Levels(depth int) (bids, asks []Level) {
	var at [2]map[int64]*Level
	for i := range at {
		at[i] = map[int64]*Level{}
	}
	for _, o := range inst.Orders {
		if o.Side > wire.SideAsk {
			continue
		}
		l := at[o.Side][o.Price]
		if l == nil {
			l = &Level{Price: o.Price}
			at[o.Side][o.Price] = l
		}
		l.Qty += o.Qty
		l.Orders++
	}
	side := func(m map[int64]*Level, desc bool) []Level {
		out := make([]Level, 0, len(m))
		for _, l := range m {
			out = append(out, *l)
		}
		slices.SortFunc(out, func(a, b Level) int {
			if desc {
				return cmp.Compare(b.Price, a.Price)
			}
			return cmp.Compare(a.Price, b.Price)
		})
		if depth > 0 && len(out) > depth {
			out = out[:depth]
		}
		return out
	}
	return side(at[wire.SideBid], true), side(at[wire.SideAsk], false)
}
