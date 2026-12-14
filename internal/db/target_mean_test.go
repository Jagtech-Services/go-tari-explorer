package db

import (
	"math"
	"testing"
)

func TestTargetMeanRoundOnce(t *testing.T) {
	for _, tc := range []struct {
		sum  string
		n    int64
		want string
	}{
		{"1", 1, "1.00"},
		{"9", 8, "1.12"}, // 1.125 rounds to the even digit.
		{"11", 8, "1.38"},
		{"399", 200, "2.00"},
		{"761831311827637489", 3, "253943770609212496.33"},
		{"36893488147419103230", 2, "18446744073709551615.00"},
		// A change of one in the sum must be observable at the largest legal
		// window even when both adjacent integers map to the same float.
		{"9223372036854775807002499", 500000, "18446744073709551614.00"},
		{"9223372036854775807002500", 500000, "18446744073709551614.00"},
		{"9223372036854775807002501", 500000, "18446744073709551614.01"},
	} {
		approx, decimal, err := (targetAggregate{&tc.sum, tc.n}).mean()
		if err != nil || approx == nil || decimal == nil || *decimal != tc.want {
			t.Errorf("mean of %s/%d should be %s, got %v (%v)", tc.sum, tc.n, tc.want, decimal, err)
		}
	}
	if approx, decimal, err := (targetAggregate{}).mean(); err != nil || approx != nil || decimal != nil {
		t.Error("no known targets must yield null in both representations")
	}
}

func TestTargetMeanUsesKnownObservations(t *testing.T) {
	d := openTestDB(t)
	for i, raw := range []uint64{math.MaxUint64, math.MaxUint64 - 1, 0} {
		seedBlockFull(t, d, uint64(i), "RXM", nil, raw)
	}
	seedBlockFull(t, d, 3, "C29", nil, 0)
	buckets, err := d.DifficultyBucketAvg(t.Context(), 10, 0, 9)
	if err != nil || len(buckets) != 1 {
		t.Fatalf("bucket count %d: %v", len(buckets), err)
	}
	row := buckets[0]
	if row.RXMDecimal == nil || *row.RXMDecimal != "18446744073709551614.50" || row.RXM == nil ||
		row.C29 != nil || row.C29Decimal != nil || row.RXTDecimal != nil {
		t.Fatalf("unexpected means %+v", row)
	}
	recent, err := d.RecentBlocksStats(t.Context(), 10, nil)
	if err != nil || len(recent.Algos) != 2 {
		t.Fatalf("algo count %d: %v", len(recent.Algos), err)
	}
	a := recent.Algos[0]
	if a.Algo != "RXM" || a.Count != 3 || a.AvgDifficultyDecimal == nil || *a.AvgDifficultyDecimal != *row.RXMDecimal ||
		recent.Algos[1].AvgDifficultyDecimal != nil {
		t.Error("homepage counts must include blocks missing a target but averages must exclude them")
	}
}
