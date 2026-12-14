// Package analysis is the glue layer for the historical-analysis feature area: it calls
// the bucketed query methods on internal/db (AlgoBucketCounts, PoolShareBucketCounts,
// BlockTimeDeltaBuckets, BlockTimeSummary, DifficultyBucketAvg) and reshapes their
// db-specific row types into the plain chartrender.Point/series-name shape that
// internal/chartrender renders into PNG bytes, and that internal/server's analysis
// handlers embed via <img> tags. Keeping this reshaping here (rather than in
// internal/server or internal/chartrender) is what lets chartrender stay entirely
// decoupled from internal/db's types and lets the server handlers stay thin
// query-params-in/template-out glue.
package analysis

import (
	"context"
	"fmt"
	"sort"

	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// DefaultBucketSize is used by internal/server's analysis handlers when the
// bucket_size query parameter is absent, matching cmd/algobuckets' own default.
const DefaultBucketSize = 1000

// DefaultTopPools caps the number of distinct pool_tag series the pool-share chart draws
// before folding the remainder into "other" (see db.PoolShareBucketCounts). 8 is picked
// as a legend size that still comfortably fits under a ~960px-wide chart without
// wrapping onto many lines or shrinking to unreadable text, while still surfacing the
// handful of pools that plausibly matter on a real Tari RandomX/SHA3X pool landscape;
// the long tail beyond that is exactly what "other" exists to absorb.
const DefaultTopPools = 8

// DefaultPoolTagMappings groups miner-supplied tags into display series.
// Keep the four known SupportXTM prefixes distinct from unrelated tags.
var DefaultPoolTagMappings = []db.PoolTagMapping{
	{MatchPrefix: "WUF", CanonicalName: "Jagtech"},
	{MatchPrefix: "Jagtech", CanonicalName: "Jagtech"},
	{MatchPrefix: "supportxtm-rxm", CanonicalName: "SupportXTM"},
	{MatchPrefix: "supportxtm-rxt", CanonicalName: "SupportXTM"},
	{MatchPrefix: "supportxtm-c29", CanonicalName: "SupportXTM"},
	{MatchPrefix: "supportxtm-sha3x", CanonicalName: "SupportXTM"},
	{MatchPrefix: "GCPOOL-SOLO", CanonicalName: "SupportXTM"},
}

// AlgoOrder is the fixed stack/legend order used for the algo-distribution chart,
// matching db.AlgoBucketRow's field order (and cmd/algobuckets' table column order).
var AlgoOrder = []string{"RXM", "RXT", "C29", "SHA3X"}

// AlgoDistribution loads db.AlgoBucketCounts for [fromHeight, toHeight] and reshapes it
// into chartrender.Points (one per bucket, one Series entry per pow-algo) ready for
// chartrender.StackedAreaChart, plus the series order/name list to pass alongside it.
func AlgoDistribution(ctx context.Context, database *db.DB, bucketSize, fromHeight, toHeight uint64) ([]chartrender.Point, []string, error) {
	rows, err := database.AlgoBucketCounts(ctx, bucketSize, fromHeight, toHeight)
	if err != nil {
		return nil, nil, fmt.Errorf("analysis: algo distribution: %w", err)
	}
	points := make([]chartrender.Point, len(rows))
	for i, r := range rows {
		points[i] = chartrender.Point{
			X: float64(r.BucketStart),
			Series: map[string]float64{
				"RXM":   float64(r.RXM),
				"RXT":   float64(r.RXT),
				"C29":   float64(r.C29),
				"SHA3X": float64(r.SHA3X),
			},
		}
	}
	return points, AlgoOrder, nil
}

// PoolOptions suggests canonical names and recent unmapped tags. Users
// can still type an older tag directly in the pool filter.
func PoolOptions(ctx context.Context, database *db.DB, mappings []db.PoolTagMapping) ([]string, error) {
	unmapped, err := database.UnmappedPoolTags(ctx, mappings)
	if err != nil {
		return nil, fmt.Errorf("analysis: pool options: %w", err)
	}

	seen := make(map[string]struct{}, len(mappings)+len(unmapped))
	var out []string
	for _, m := range mappings {
		if _, ok := seen[m.CanonicalName]; ok {
			continue
		}
		seen[m.CanonicalName] = struct{}{}
		out = append(out, m.CanonicalName)
	}
	for _, tag := range unmapped {
		if _, ok := seen[tag]; ok {
			continue
		}
		seen[tag] = struct{}{}
		out = append(out, tag)
	}
	sort.Strings(out)
	return out, nil
}

// PoolShare loads db.PoolShareBucketCounts for [fromHeight, toHeight] (capped to topN
// distinct mapped pool tags, see db.PoolShareBucketCounts) and reshapes its "long" row
// format (one row per bucket+pool combination) into chartrender.Points (one per bucket,
// one Series entry per pool key) plus a deterministic series order for
// chartrender.StackedAreaChart: pool keys ordered by total block count across the
// queried range descending, with "unknown" and "other" always sorted last (in that
// order) regardless of their totals, so the "real pool" bands stack together below the
// catch-all bands at the top rather than an arbitrary/unstable interleaving.
//
// mappings folds known tag families (e.g. every WUFJagtech*/WUF  Ahri   -shaped tag)
// into one canonical series before the topN/ordering logic runs - see
// db.PoolTagMapping and DefaultPoolTagMappings. Pass nil to disable folding entirely.
func PoolShare(ctx context.Context, database *db.DB, bucketSize, fromHeight, toHeight uint64, topN int, mappings []db.PoolTagMapping) ([]chartrender.Point, []string, error) {
	rows, err := database.PoolShareBucketCounts(ctx, bucketSize, fromHeight, toHeight, topN, mappings)
	if err != nil {
		return nil, nil, fmt.Errorf("analysis: pool share: %w", err)
	}

	pointsByBucket := map[uint64]map[string]float64{}
	var bucketOrder []uint64
	totals := map[string]uint64{}
	for _, r := range rows {
		if _, ok := pointsByBucket[r.BucketStart]; !ok {
			pointsByBucket[r.BucketStart] = map[string]float64{}
			bucketOrder = append(bucketOrder, r.BucketStart)
		}
		pointsByBucket[r.BucketStart][r.PoolTag] += float64(r.Count)
		totals[r.PoolTag] += uint64(r.Count)
	}

	seriesOrder := poolSeriesOrder(totals)

	points := make([]chartrender.Point, len(bucketOrder))
	for i, bucket := range bucketOrder {
		values := pointsByBucket[bucket]
		// No rows for one pool in an indexed bucket means its count is zero.
		for _, pool := range seriesOrder {
			if _, ok := values[pool]; !ok {
				values[pool] = 0
			}
		}
		points[i] = chartrender.Point{X: float64(bucket), Series: values}
	}
	return points, seriesOrder, nil
}

// poolSeriesOrder orders pool keys by descending total block count, with the "unknown"
// and "other" catch-all keys always sorted last (in that order) regardless of their
// totals - see PoolShare's doc comment for why.
func poolSeriesOrder(totals map[string]uint64) []string {
	var real []string
	for key := range totals {
		if key == "unknown" || key == "other" {
			continue
		}
		real = append(real, key)
	}
	// Simple insertion sort by descending total, stable on key name for equal totals -
	// the series count here is bounded by topN (single digits in practice), so O(n^2)
	// is irrelevant.
	for i := 1; i < len(real); i++ {
		for j := i; j > 0 && (totals[real[j]] > totals[real[j-1]] ||
			(totals[real[j]] == totals[real[j-1]] && real[j] < real[j-1])); j-- {
			real[j], real[j-1] = real[j-1], real[j]
		}
	}
	out := real
	if _, ok := totals["unknown"]; ok {
		out = append(out, "unknown")
	}
	if _, ok := totals["other"]; ok {
		out = append(out, "other")
	}
	return out
}

const BlockTimeSeriesName = "Median block time (s)"

// BlockTimePoints derives the chart directly from the rows shown in the table.
// An indexed bucket without a predecessor has no defined median.
func BlockTimePoints(rows []db.BlockTimeBucketRow) []chartrender.Point {
	points := make([]chartrender.Point, len(rows))
	for i, r := range rows {
		points[i].X = float64(r.BucketStart)
		if r.MedianSeconds != nil {
			points[i].Series = map[string]float64{BlockTimeSeriesName: *r.MedianSeconds}
		}
	}
	return points
}

// Difficulty omits unavailable averages. A missing key must remain a gap in
// the corresponding panel and render as n/a in its HTML table.
func Difficulty(ctx context.Context, database *db.DB, bucketSize, fromHeight, toHeight uint64) ([]chartrender.Point, []string, error) {
	rows, err := database.DifficultyBucketAvg(ctx, bucketSize, fromHeight, toHeight)
	if err != nil {
		return nil, nil, fmt.Errorf("analysis: difficulty: %w", err)
	}
	return DifficultyPoints(rows), AlgoOrder, nil
}

// DifficultyPoints projects one set of bucket rows into plot coordinates.
// HTML also uses the original decimal values from those same rows.
func DifficultyPoints(rows []db.DifficultyBucketRow) []chartrender.Point {
	points := make([]chartrender.Point, len(rows))
	for i, r := range rows {
		series := map[string]float64{}
		if r.RXM != nil {
			series["RXM"] = *r.RXM
		}
		if r.RXT != nil {
			series["RXT"] = *r.RXT
		}
		if r.C29 != nil {
			series["C29"] = *r.C29
		}
		if r.SHA3X != nil {
			series["SHA3X"] = *r.SHA3X
		}
		points[i] = chartrender.Point{X: float64(r.BucketStart), Series: series}
	}
	return points
}

// PoolAlgoBreakdown loads db.AlgoBucketCountsForPool for [fromHeight, toHeight], scoped
// to canonicalName via mappings (see db.PoolTagMapping / db.AlgoBucketCountsForPool),
// and reshapes it into chartrender.Points using the same RXM/RXT/C29/SHA3X series shape
// as AlgoDistribution - this is AlgoDistribution filtered down to one pool operator's
// merged tag family, showing which algo(s) that operator's nodes actually mine.
//
// This is a general mechanism, not hardcoded to any one pool: canonicalName is any
// name present in mappings' CanonicalName fields (or, if absent from mappings, treated
// as a literal unmapped pool_tag - see db.AlgoBucketCountsForPool), so it works for
// the repo owner's own "Jagtech" series today and for any other pool operator's merged
// series added to the mapping later.
func PoolAlgoBreakdown(ctx context.Context, database *db.DB, bucketSize, fromHeight, toHeight uint64, mappings []db.PoolTagMapping, canonicalName string) ([]chartrender.Point, []string, error) {
	rows, err := database.AlgoBucketCountsForPool(ctx, bucketSize, fromHeight, toHeight, mappings, canonicalName)
	if err != nil {
		return nil, nil, fmt.Errorf("analysis: pool algo breakdown: %w", err)
	}
	points := make([]chartrender.Point, len(rows))
	for i, r := range rows {
		points[i] = chartrender.Point{
			X: float64(r.BucketStart),
			Series: map[string]float64{
				"RXM":   float64(r.RXM),
				"RXT":   float64(r.RXT),
				"C29":   float64(r.C29),
				"SHA3X": float64(r.SHA3X),
			},
		}
	}
	return points, AlgoOrder, nil
}

// rewardPoint retains exact micro-minotari for tables. When even one reward
// is unknown, its series total cannot be inferred from the known subtotal.
func rewardPoint(height uint64, amounts map[string]uint64, unknown map[string]int64) chartrender.Point {
	values := make(map[string]float64, len(amounts))
	for name, amount := range amounts {
		if unknown[name] > 0 {
			delete(amounts, name)
			continue
		}
		values[name] = float64(amount)
	}
	return chartrender.Point{X: float64(height), Series: values, Exact: amounts}
}

func RewardsByAlgo(ctx context.Context, database *db.DB, bucketSize, fromHeight, toHeight uint64) ([]chartrender.Point, []string, error) {
	rows, err := database.RewardBucketCountsByAlgo(ctx, bucketSize, fromHeight, toHeight)
	if err != nil {
		return nil, nil, fmt.Errorf("analysis: rewards by algo: %w", err)
	}
	points := make([]chartrender.Point, len(rows))
	for i, r := range rows {
		points[i] = rewardPoint(r.BucketStart,
			map[string]uint64{"RXM": r.RXM, "RXT": r.RXT, "C29": r.C29, "SHA3X": r.SHA3X},
			map[string]int64{"RXM": r.RXMUnknown, "RXT": r.RXTUnknown, "C29": r.C29Unknown, "SHA3X": r.SHA3XUnknown})
	}
	return points, AlgoOrder, nil
}

func RewardsByPool(ctx context.Context, database *db.DB, bucketSize, fromHeight, toHeight uint64, topN int, mappings []db.PoolTagMapping) ([]chartrender.Point, []string, error) {
	rows, err := database.RewardBucketCountsByPool(ctx, bucketSize, fromHeight, toHeight, topN, mappings)
	if err != nil {
		return nil, nil, fmt.Errorf("analysis: rewards by pool: %w", err)
	}
	amounts := map[uint64]map[string]uint64{}
	unknown := map[uint64]map[string]int64{}
	totals := map[string]uint64{}
	var buckets []uint64
	for _, r := range rows {
		h := r.BucketStart
		if amounts[h] == nil {
			amounts[h] = map[string]uint64{}
			unknown[h] = map[string]int64{}
			buckets = append(buckets, h)
		}
		amounts[h][r.PoolTag] = r.Reward
		unknown[h][r.PoolTag] = r.Unknown
		totals[r.PoolTag] += r.Reward
	}
	names := poolSeriesOrder(totals)
	points := make([]chartrender.Point, len(buckets))
	for i, h := range buckets {
		for _, name := range names {
			if _, ok := amounts[h][name]; !ok {
				amounts[h][name] = 0
			}
		}
		points[i] = rewardPoint(h, amounts[h], unknown[h])
	}
	return points, names, nil
}
