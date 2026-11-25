// Derived from malbeclabs/edge-feed-spec under the Apache License 2.0 (see NOTICE).
// Modified: renamed, decode side only, reworded.

package wire

import (
	"strconv"
	"strings"
)

// Scale formats the fixed-point value v * 10^exp as an exact decimal string, as given by an
// InstrumentDefinition's PriceExponent or QtyExponent. Scale(970005, -1) is "97000.5".
func Scale[T int64 | uint64](v T, exp int8) string {
	neg := v < 0
	var digits string
	if neg {
		digits = strconv.FormatUint(-uint64(v), 10) // two's complement: exact even for MinInt64
	} else {
		digits = strconv.FormatUint(uint64(v), 10)
	}
	if exp >= 0 {
		if v != 0 {
			digits += strings.Repeat("0", int(exp))
		}
	} else {
		n := -int(exp) // -exp overflows int8 at -128
		if len(digits) <= n {
			digits = strings.Repeat("0", n-len(digits)+1) + digits
		}
		digits = digits[:len(digits)-n] + "." + digits[len(digits)-n:]
	}
	if neg {
		return "-" + digits
	}
	return digits
}
