// Format the same bucket rows used by the median block time chart.
package server

import (
	"strconv"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// formatMaxSecondsPtr renders a nullable max-seconds value as a plain integer string,
// "n/a" when nil - mirroring newBlockTimeSummaryView's inline maxStr logic for the
// page-wide stat-card panel.
func formatMaxSecondsPtr(v *int64) string {
	if v == nil {
		return "n/a"
	}
	return strconv.FormatInt(*v, 10)
}

// newBlockTimeBucketTableView shapes []db.BlockTimeBucketRow (the per-bucket
// mean/median/stddev/max/sample-count rows from db.BlockTimeDeltaBuckets) into an
// *analysisTableView for the block-time page's data table, additive to (not a
// replacement for) the existing page-wide db.BlockTimeSummaryRow stat-card panel built
// by newBlockTimeSummaryView. Never panics on an empty rows slice - it just produces a
// header-only table with zero data rows, matching newAnalysisTableView's own
// empty-input behavior.
func newBlockTimeBucketTableView(rows []db.BlockTimeBucketRow) *analysisTableView {
	columns := []string{"Bucket", "Mean (s)", "Median (s)", "StdDev (s)", "Max (s)", "Samples"}

	out := make([]analysisTableRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, analysisTableRow{
			Height: humanizeInt(int64(r.BucketStart)),
			Values: []string{
				formatSecondsPtr(r.MeanSeconds),
				formatSecondsPtr(r.MedianSeconds),
				formatSecondsPtr(r.StdDevSeconds),
				formatMaxSecondsPtr(r.MaxSeconds),
				humanizeInt(r.SampleCount),
			},
		})
	}

	return &analysisTableView{Columns: columns, Rows: out}
}
