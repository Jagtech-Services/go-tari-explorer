package reconcile

import (
	"errors"
	"math"
)

// Tari v6.3.0 transaction_components/src/consensus/consensus_constants.rs.
// Index by the on-wire algorithm ID, RXM, SHA3X, RXT, C29. A zero range
// means that algorithm is not yet active at the requested height.
type targetRange struct{ min, max uint64 }

func bounds(network uint32, height uint64) [4]targetRange {
	const top = math.MaxUint64
	switch network {
	case 0:
		if height < 15_000 {
			return [4]targetRange{{12_000_000, top}, {4_500_000_000_000, top}}
		}
		out := [4]targetRange{{1_200_000, top}, {150_000_000_000, top}, {1_200_000, top}}
		if height >= 95_000 {
			out[3] = targetRange{1, top}
		}
		return out
	case 38:
		out := [4]targetRange{{60_000, top}, {60_000_000, top}}
		if height >= 52_000 {
			out[1].max = 60_000_000_000
			out[2] = targetRange{600, top}
		}
		if height >= 82_000 {
			out[0].max = 60_000_000
			out[3] = targetRange{1, top}
		}
		return out
	case 16:
		return [4]targetRange{{1, 1}, {1, 1}, {1, 1}, {1, 1}}
	default:
		return [4]targetRange{}
	}
}

func activeAlgorithm(network uint32, height, algorithm uint64) bool {
	return algorithm < 4 && bounds(network, height)[algorithm].min != 0
}

func backoffCap(network uint32, height uint64) uint64 {
	switch {
	case network == 16:
		return 32 // LocalNet clamps every target to 1.
	case network != 38 || height < 860_000:
		return 1
	case height < 869_000:
		return 32
	case height < 884_000:
		return 2
	default:
		return 8
	}
}

const maxLookback = 5 // log2(32), including runs spanning a fork boundary.

// Carry the trailing run between batches, even before backoff activates.
// The current block is pushed only after checking its target.
type algoRun struct {
	last, count uint64
}

func (r *algoRun) push(algorithm uint64) {
	if r.last != algorithm {
		r.last, r.count = algorithm, 0
	}
	r.count = min(r.count+1, maxLookback)
}

// The base comes from LWMA replay or, without a prefix, from the archive.
// Check bounds and saturate the product as in target_difficulty_window.rs.
func (r algoRun) adjusted(network uint32, height, algorithm, base uint64) (uint64, error) {
	if !activeAlgorithm(network, height, algorithm) || height == 0 {
		return 0, errors.New("no target for height and algorithm")
	}
	limit := bounds(network, height)[algorithm]
	if base < limit.min || base > limit.max {
		return 0, errors.New("base target outside consensus bounds")
	}
	modifier := uint64(1)
	if r.last == algorithm {
		modifier = min(uint64(1)<<r.count, backoffCap(network, height))
	}
	if base > limit.max/modifier {
		return limit.max, nil
	}
	return base * modifier, nil
}
