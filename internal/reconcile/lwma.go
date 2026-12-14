package reconcile

import (
	"errors"
	"math"
	"math/bits"
)

// Tari v6.3.0 consensus_constants.rs selects the parameters at the height
// being predicted. A window of N gaps needs N+1 prior same-algorithm blocks.
const (
	maxGaps   = 90
	lwmaScale = 32 // fixed even when the active backoff cap is lower
)

func lwmaParameters(network uint32, height uint64) (seconds uint64, gaps int) {
	if network == 38 {
		if height >= 860_000 {
			return 60, 45
		}
		return 60, maxGaps
	}
	switch {
	case height < 15_000:
		return 240, maxGaps
	case height < 95_000:
		return 360, maxGaps
	case height < 350_000:
		return 480, maxGaps
	default:
		return 480, 45
	}
}

type targetSample struct {
	timestamp, base, adjusted uint64
}

// rawLWMA follows core/src/proof_of_work/lwma_diff.rs. Zero represents
// None, which falls back to the algorithm's minimum. Only predict's own
// positive targets enter the window. All divisions truncate at the same
// stage as the reference, including the mean before multiplying by k.
func rawLWMA(samples []targetSample, seconds uint64) uint64 {
	if len(samples) < 2 {
		return 0
	}
	previous := samples[0].timestamp
	limit := 6 * seconds * lwmaScale
	var weighted, sumHi, sumLo uint64
	for i, s := range samples[1:] {
		// Repair regressions only within this calculation. Store the original
		// timestamps so the next window starts from its own oldest sample.
		if previous == math.MaxUint64 {
			return 0
		}
		now := max(s.timestamp, previous+1)
		gap := min(now-previous, limit*lwmaScale)
		previous = now

		// The closing block's effective modifier may be fractional when
		// clamped at a ceiling. The capped gap times 32 fits uint64 and
		// base <= adjusted, so this 128-bit product divides into 64 bits.
		scaled := gap * lwmaScale
		if s.adjusted > s.base {
			hi, lo := bits.Mul64(scaled, s.base)
			scaled, _ = bits.Div64(hi, lo, s.adjusted)
		}
		weighted += min(scaled, limit) * uint64(i+1)
		var carry uint64
		sumLo, carry = bits.Add64(sumLo, s.base, 0)
		sumHi += carry
	}
	if weighted == 0 {
		return 0
	}
	// At most 90 terms of at most 6*480*32, weighted by 1..90. Both
	// weighted and k fit uint64, but the sum and final product need u128.
	n := uint64(len(samples) - 1)
	mean, _ := bits.Div64(sumHi, sumLo, n)
	k := n * (n + 1) * seconds * lwmaScale / 2
	hi, lo := bits.Mul64(mean, k)
	if hi >= weighted {
		return math.MaxUint64
	}
	raw, _ := bits.Div64(hi, lo, weighted)
	return raw
}

// Retain historical target pairs, including the modifier in force when
// each gap closed. No window is reset at an algorithm or fork boundary.
type lwmaReplay struct {
	network uint32
	next    uint64
	run     algoRun
	windows [4]struct {
		rows [maxGaps + 1]targetSample
		size int
	}
}

// predict accepts only linked header data, never archive or SQL targets.
func (r *lwmaReplay) predict(height, timestamp, algorithm uint64) (base, adjusted uint64, err error) {
	if height != r.next || !activeAlgorithm(r.network, height, algorithm) {
		return 0, 0, errors.New("unexpected LWMA height or algorithm")
	}
	window := &r.windows[algorithm]
	if height == 0 {
		g, ok := publicGenesis(r.network)
		if !ok || timestamp != g.timestamp || algorithm != 1 {
			return 0, 0, errors.New("invalid LWMA genesis")
		}
		// Genesis opens the first SHA3X gap with Difficulty::min(). It
		// never contributes to a mean. The explorer marker stays 0/null.
		window.rows[0] = targetSample{timestamp, 1, 1}
		window.size = 1
	} else {
		seconds, gaps := lwmaParameters(r.network, height)
		rows := window.rows[max(0, window.size-gaps-1):window.size]
		limits := bounds(r.network, height)[algorithm]
		base = min(limits.max, max(limits.min, rawLWMA(rows, seconds)))
		adjusted, err = r.run.adjusted(r.network, height, algorithm, base)
		if err != nil {
			return 0, 0, err
		}
		if window.size == len(window.rows) {
			window.size = copy(window.rows[:], window.rows[1:])
		}
		window.rows[window.size] = targetSample{timestamp, base, adjusted}
		window.size++
	}
	r.run.push(algorithm)
	r.next++
	return base, adjusted, nil
}
