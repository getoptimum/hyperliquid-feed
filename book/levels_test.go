// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package book

import (
	"slices"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

func TestLevels(t *testing.T) {
	inst := &Instrument{Orders: map[uint64]Order{}}
	for i, o := range []Order{
		{Side: wire.SideBid, Price: 99, Qty: 1},
		{Side: wire.SideBid, Price: 100, Qty: 2},
		{Side: wire.SideBid, Price: 100, Qty: 3},
		{Side: wire.SideBid, Price: 98, Qty: 1},
		{Side: wire.SideAsk, Price: 102, Qty: 4},
		{Side: wire.SideAsk, Price: 101, Qty: 5},
	} {
		o.ID = uint64(i)
		inst.Orders[o.ID] = o
	}
	bids, asks := inst.Levels(2)
	if want := []Level{{100, 5, 2}, {99, 1, 1}}; !slices.Equal(bids, want) {
		t.Errorf("bids %v, want %v", bids, want)
	}
	if want := []Level{{101, 5, 1}, {102, 4, 1}}; !slices.Equal(asks, want) {
		t.Errorf("asks %v, want %v", asks, want)
	}
	if bids, _ := inst.Levels(0); len(bids) != 3 {
		t.Errorf("depth 0 kept %d bid levels", len(bids))
	}
}
