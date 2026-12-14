package reconcile

import (
	"encoding/hex"
	"math/big"
)

// Each factor starts at one at genesis. Accumulate only the independently
// predicted raw targets, never the proof scores or the backoff-adjusted bar.
// Four uint128 factors can require the full 512-bit public work field.
type targetSums [4]big.Int

func (s *targetSums) add(algorithm, raw uint64) {
	var term big.Int
	s[algorithm].Add(&s[algorithm], term.SetUint64(raw))
}

// Tari v6.3.0 starts counting C29 in the product after mining it has
// already begun. The first included factor must contain all earlier C29
// targets, including those from before the product changed.
func (s *targetSums) work(network uint32, height uint64) string {
	one, product := big.NewInt(1), big.NewInt(1)
	for i := range s {
		if i == 3 && (network == 0 && height < 126_000 || network == 38 && height < 181_000) {
			break
		}
		var factor big.Int
		product.Mul(product, factor.Add(&s[i], one))
	}
	return hex.EncodeToString(product.Bytes())
}
