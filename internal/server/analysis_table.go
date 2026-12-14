// Data-table shaping for the historical-analysis HTML views: turns the same
// []chartrender.Point + series-name order already fetched for the PNG charts into a
// template-friendly row structure, so each analysis page can render a plain HTML table
// below its chart without a second query.
package server

import (
	"math"

	"github.com/Jagtech-Services/go-tari-explorer/internal/analysis"
	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// analysisTableView is what templates/analysis_view.html renders as the data table.
type analysisTableView struct {
	Columns []string // header row: "Height" + series names in order
	Rows    []analysisTableRow
}

// analysisTableRow is a single bucket's worth of formatted values, in Columns order.
type analysisTableRow struct {
	Height string   // bucket start height, ALWAYS formatted as a comma-grouped integer (no decimal point)
	Values []string // one formatted string per series, same order as Columns[1:]
}

// formatBucketHeight renders a bucket-start height (Point.X) as a comma-grouped
// integer string, no decimal point, ever - rounding to the nearest integer first so a
// pathological non-integral float (float noise, etc.) never panics or leaks a
// fractional part into the table. This is a data-table axis value meant for skimming,
// not a link target/identifier, so (unlike blocks_list.html's per-row Height) it gets
// the same comma-grouping as any other displayed quantity.
func formatBucketHeight(x float64) string {
	return humanizeInt(int64(math.Round(x)))
}

// formatSeriesValue renders a single series value for one table cell. When isCount is
// true the value is a block count and is rendered as a comma-grouped rounded integer
// (no decimal point, matching formatBucketHeight's rounding behavior). Otherwise the
// value is rendered with 2 decimal places (and comma-grouped on the integer part),
// matching the AvgDifficultyDisplay/formatSecondsPtr convention already used elsewhere
// in this package.
func formatSeriesValue(v float64, isCount bool) string {
	if isCount {
		return humanizeInt(int64(math.Round(v)))
	}
	return humanizeFloat(v, 2)
}

// The same ordered series is used for both a table and its chart.
func newAnalysisTableView(points []chartrender.Point, order []string, isCount bool) *analysisTableView {
	return seriesTable(points, order, func(pt chartrender.Point, name string) string { return formatSeriesValue(pt.Series[name], isCount) })
}

func newRewardsTableView(points []chartrender.Point, order []string) *analysisTableView {
	return seriesTable(points, order, func(pt chartrender.Point, name string) string {
		if amount, ok := pt.Exact[name]; ok {
			return formatMicroMinotari(amount)
		}
		return formatMicroMinotari(uint64(math.Round(pt.Series[name])))
	})
}

func seriesTable(points []chartrender.Point, order []string, format func(chartrender.Point, string) string) *analysisTableView {
	table := &analysisTableView{Columns: append([]string{"Height"}, order...), Rows: make([]analysisTableRow, len(points))}
	for i, pt := range points {
		values := make([]string, len(order))
		for j, name := range order {
			values[j] = "n/a"
			if _, ok := pt.Series[name]; ok {
				values[j] = format(pt, name)
			}
		}
		table.Rows[i] = analysisTableRow{Height: formatBucketHeight(pt.X), Values: values}
	}
	return table
}

// The database rounds raw target means from exact sums. Do not route those
// digits through a chart's binary64 coordinates before displaying them.
func groupedMean(decimal string) string {
	whole, fraction, _ := cutLastDot(decimal)
	return groupDigits(whole) + "." + fraction
}

func newDifficultyTable(rows []db.DifficultyBucketRow) *analysisTableView {
	table := &analysisTableView{Columns: append([]string{"Height"}, analysis.AlgoOrder...), Rows: make([]analysisTableRow, len(rows))}
	for i, row := range rows {
		values := []string{"n/a", "n/a", "n/a", "n/a"}
		for j, mean := range []*string{row.RXMDecimal, row.RXTDecimal, row.C29Decimal, row.SHA3XDecimal} {
			if mean != nil {
				values[j] = groupedMean(*mean)
			}
		}
		table.Rows[i] = analysisTableRow{Height: humanizeUint(row.BucketStart), Values: values}
	}
	return table
}
