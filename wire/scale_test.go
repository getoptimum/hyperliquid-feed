// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire_test

import (
	"math"
	"strings"
	"testing"

	"github.com/getoptimum/hyperliquid-feed/wire"
)

func TestScale(t *testing.T) {
	for _, c := range []struct {
		v    int64
		exp  int8
		want string
	}{
		{970005, -1, "97000.5"},
		{5, -3, "0.005"},
		{-5, -3, "-0.005"},
		{0, -2, "0.00"},
		{12, 0, "12"},
		{12, 2, "1200"},
		{0, 2, "0"},
		{math.MinInt64, -2, "-92233720368547758.08"},
		{5, -128, "0." + strings.Repeat("0", 127) + "5"},
	} {
		if got := wire.Scale(c.v, c.exp); got != c.want {
			t.Errorf("Scale(%d, %d) = %q, want %q", c.v, c.exp, got, c.want)
		}
	}
	if got := wire.Scale(uint64(math.MaxUint64), -4); got != "1844674407370955.1615" {
		t.Errorf("uint64: %q", got)
	}
}
