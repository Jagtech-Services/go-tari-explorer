package reconcile

import (
	"math"
	"strings"
	"testing"
)

func TestCumulativeWorkTransitions(t *testing.T) {
	for _, tc := range []struct {
		network uint32
		height  uint64
	}{{0, 126_000}, {38, 181_000}} {
		var sums targetSums
		if sums.work(tc.network, 0) != "01" {
			t.Fatal("genesis work")
		}
		sums.add(0, 1)
		sums.add(1, 2)
		sums.add(2, 4)
		sums.add(3, 6)
		sums.add(3, 4)
		// The fourth factor is eleven with all accumulated C29 targets.
		if got := sums.work(tc.network, tc.height-1); got != "1e" {
			t.Errorf("network %d pre-activation work: %s, want 30", tc.network, got)
		}
		if got := sums.work(tc.network, tc.height); got != "014a" {
			t.Errorf("network %d activated work: %s, want 330", tc.network, got)
		}
	}
}

func TestWorkBeyondUint64(t *testing.T) {
	var sums targetSums
	for i := range sums {
		sums.add(uint64(i), math.MaxUint64)
	}
	// Four factors of 2^64. Even the genesis offset must not wrap.
	if got := sums.work(0, 126_000); got != "01"+strings.Repeat("00", 32) {
		t.Fatalf("truncated work: %s", got)
	}
}
