package reconcile

import (
	"math"
	"testing"
)

func TestAlgorithmActivation(t *testing.T) {
	for _, tc := range []struct {
		network        uint32
		height, active uint64
	}{
		{0, 0, 2}, {0, 14999, 2}, {0, 15000, 3}, {0, 94999, 3}, {0, 95000, 4},
		{38, 0, 2}, {38, 51999, 2}, {38, 52000, 3}, {38, 81999, 3}, {38, 82000, 4},
		{16, 0, 4},
	} {
		for algorithm := uint64(0); algorithm <= 4; algorithm++ {
			if got := activeAlgorithm(tc.network, tc.height, algorithm); got != (algorithm < tc.active) {
				t.Fatalf("%+v algorithm %d active=%t", tc, algorithm, got)
			}
		}
	}
}

func TestAdjustedTargetSchedule(t *testing.T) {
	// Feed the same run across activation. MainNet at 350k changes the
	// difficulty window but deliberately leaves backoff disabled.
	run := algoRun{}
	for range 10 {
		run.push(2)
	}
	for _, tc := range []struct {
		network      uint32
		height, want uint64
	}{
		{0, 349999, 1}, {0, 350000, 1}, {0, 900000, 1},
		{38, 859999, 1}, {38, 860000, 32}, {38, 868999, 32},
		{38, 869000, 2}, {38, 883999, 2}, {38, 884000, 8}, {38, 900000, 8},
	} {
		const base = 1_200_000
		if got, err := run.adjusted(tc.network, tc.height, 2, base); err != nil || got != tc.want*base {
			t.Fatalf("%+v adjusted=%d: %v", tc, got, err)
		}
	}
	if got, err := run.adjusted(38, 860000, 2, math.MaxUint64/2); err != nil || got != math.MaxUint64 {
		t.Fatalf("overflow: %d %v", got, err)
	}
	if got, err := run.adjusted(16, 10, 2, 1); err != nil || got != 1 {
		t.Fatalf("LocalNet clamp: %d %v", got, err)
	}
	for _, tc := range []struct {
		network            uint32
		height, algo, base uint64
	}{
		{0, 14999, 0, 1_200_000}, {0, 15000, 2, 1_199_999}, {0, 14999, 2, 1_200_000},
		{38, 52000, 1, 60_000_000_001}, {38, 82000, 0, 60_000_001}, {38, 81999, 3, 1}, {16, 1, 0, 2},
	} {
		if _, err := run.adjusted(tc.network, tc.height, tc.algo, tc.base); err == nil {
			t.Fatalf("accepted invalid target %+v", tc)
		}
	}
	run.push(0)
	if got, err := run.adjusted(38, 860000, 0, 50_000_000); err != nil || got != 60_000_000 {
		t.Fatalf("RXM upper bound: %d %v", got, err)
	}
}

func TestObservedAdjustedTargets(t *testing.T) {
	// Consecutive Esmeralda v6.3.0 GetNetworkDifficulty observations,
	// starting after the RXT block at height 1,108,402.
	run := algoRun{}
	run.push(2)
	for i, tc := range []struct{ algo, base, adjusted uint64 }{
		{2, 1371, 2742}, {1, 60_000_000, 60_000_000}, {2, 1420, 1420},
		{2, 1457, 2914}, {2, 1517, 6068}, {1, 60_000_000, 60_000_000},
	} {
		got, err := run.adjusted(38, 1_108_403+uint64(i), tc.algo, tc.base)
		if err != nil || got != tc.adjusted {
			t.Fatalf("observed row %d adjusted %d, want %d: %v", i, got, tc.adjusted, err)
		}
		run.push(tc.algo)
	}
}
