// Height-bucketed HTML, PNG and JSON reports share the same request bounds.
package server

import (
	"encoding/base64"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Jagtech-Services/go-tari-explorer/internal/analysis"
	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

const (
	defaultAnalysisWindowBlocks = 10_000
	maxAnalysisHeights          = 500_000
)

type analysisParams struct{ BucketSize, From, To uint64 }

func (s *Server) analysisRequest(w http.ResponseWriter, r *http.Request) (analysisParams, bool) {
	reject := func(status int, message string) (analysisParams, bool) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			writeJSONError(w, status, message)
		} else {
			pageError(w, r, message, status)
		}
		return analysisParams{}, false
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return reject(400, "Invalid query parameters")
	}
	p := analysisParams{BucketSize: analysis.DefaultBucketSize}
	fields := []struct {
		name string
		dst  *uint64
	}{{"bucket_size", &p.BucketSize}, {"from", &p.From}, {"to", &p.To}}
	for _, f := range fields {
		values, ok := q[f.name]
		if !ok {
			continue
		}
		// Height coordinates must remain exact in a float64 chart and a browser.
		n, err := strconv.ParseUint(values[0], 10, 53)
		if err != nil || len(values) != 1 {
			return reject(400, "Invalid "+f.name+" parameter")
		}
		*f.dst = n
	}
	if p.BucketSize == 0 {
		return reject(400, "Bucket size must be positive")
	}
	if len(q["pool"]) > 1 || !utf8.ValidString(q.Get("pool")) || len(q.Get("pool")) > 512 || strings.ContainsRune(q.Get("pool"), 0) {
		return reject(400, "Invalid pool name")
	}
	if !q.Has("to") {
		p.To, err = s.DB.MaxIndexedHeight(r.Context())
		if err != nil {
			log.Printf("server: analysis height: %v", err)
			return reject(503, "Cannot determine the indexed height")
		}
	}
	if !q.Has("from") && p.To > defaultAnalysisWindowBlocks {
		p.From = p.To - defaultAnalysisWindowBlocks
	}
	if p.From > p.To {
		return reject(400, "From must not exceed To")
	}
	if p.To-p.From >= maxAnalysisHeights {
		return reject(400, "Choose at most 500,000 block heights")
	}
	// Count aligned buckets, including a partial bucket at either end.
	if p.To/p.BucketSize-p.From/p.BucketSize >= chartrender.MaxPoints {
		return reject(400, fmt.Sprintf("Increase bucket size or select at most %d buckets", chartrender.MaxPoints))
	}
	if err := s.DB.CheckHeaderSpan(r.Context(), requestState(r), p.From, p.To); err != nil {
		log.Printf("server: check analysis interval: %v", err)
		unavailable(w, r)
		return analysisParams{}, false
	}
	return p, true
}

func (s *Server) handleAnalysisIndex(w http.ResponseWriter, r *http.Request) {
	if err := s.analysisIndexTmpl.Execute(w, nil); err != nil {
		log.Printf("server: analysis index: %v", err)
	}
}

type analysisViewData struct {
	Title               string
	ImgSrc              template.URL
	Params              analysisParams
	Index               db.ChainState
	IndexStatus         string
	Summary             *blockTimeSummaryView
	Difficulty, Rewards bool
	Table               *analysisTableView
	Pool                string
	PoolOptions         []string
}

type blockTimeSummaryView struct {
	Mean, Median, StdDev, Max string
	SampleCount               int64
}

func formatSecondsPtr(v *float64) string {
	if v == nil {
		return "n/a"
	}
	return strconv.FormatFloat(*v, 'f', 2, 64)
}

func newBlockTimeSummaryView(r db.BlockTimeSummaryRow) blockTimeSummaryView {
	return blockTimeSummaryView{Mean: formatSecondsPtr(r.Mean), Median: formatSecondsPtr(r.Median), StdDev: formatSecondsPtr(r.StdDev), Max: formatMaxSecondsPtr(r.Max), SampleCount: r.SampleCount}
}

func parsePoolAlgoBreakdownPool(r *http.Request) string {
	if pool := r.URL.Query().Get("pool"); pool != "" {
		return pool
	}
	if len(analysis.DefaultPoolTagMappings) == 0 {
		return ""
	}
	return analysis.DefaultPoolTagMappings[0].CanonicalName
}

// Include unindexed interior buckets so lines never bridge a hole in the
// indexed history. The request limit applies before allocating this grid.
func (p analysisParams) chartGrid(points []chartrender.Point) []chartrender.Point {
	if len(points) < 2 {
		return points
	}
	first := uint64(points[0].X) / p.BucketSize
	last := uint64(points[len(points)-1].X) / p.BucketSize
	if last-first+1 == uint64(len(points)) {
		return points
	}
	out := make([]chartrender.Point, last-first+1)
	for i := range out {
		out[i].X = float64((first + uint64(i)) * p.BucketSize)
	}
	for _, pt := range points {
		out[uint64(pt.X)/p.BucketSize-first] = pt
	}
	return out
}

// Chart and table use the same observations. Embedding the generated PNG
// avoids repeating aggregation and avoids a second read across a chain update.
// Only internally generated image bytes reach this trusted URL.
func embeddedPNG(data []byte) template.URL {
	return template.URL("data:image/png;base64," + base64.StdEncoding.EncodeToString(data))
}

func writePNG(w http.ResponseWriter, data []byte) {
	w.Header().Set("Content-Type", "image/png")
	if _, err := w.Write(data); err != nil {
		log.Printf("server: write chart: %v", err)
	}
}

func (s *Server) handleAnalysisChart(w http.ResponseWriter, r *http.Request) {
	p, ok := s.analysisRequest(w, r)
	if !ok {
		return
	}
	pngOnly := strings.HasSuffix(r.URL.Path, ".png")
	name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/analysis/"), ".png")
	state := requestState(r)
	data := analysisViewData{Params: p, Index: state, IndexStatus: indexStatus(state)}
	chart, err := s.analysisChart(r, name, &data, pngOnly)
	if err != nil {
		log.Printf("server: analysis %s: %v", name, err)
		pageError(w, r, "Unable to load chart data", http.StatusInternalServerError)
		return
	}
	if pngOnly {
		writePNG(w, chart)
		return
	}
	data.ImgSrc = embeddedPNG(chart)
	if err := s.analysisViewTmpl.Execute(w, data); err != nil {
		log.Printf("server: render analysis: %v", err)
	}
}

func (s *Server) analysisChart(r *http.Request, name string, data *analysisViewData, pngOnly bool) ([]byte, error) {
	const xLabel = "Bucket start height"
	ctx, p := r.Context(), data.Params
	size, from, to := p.BucketSize, p.From, p.To
	var points []chartrender.Point
	var order []string
	var err error
	mappings := analysis.DefaultPoolTagMappings
	switch name {
	case "algo-distribution":
		data.Title = "Algo Distribution"
		points, order, err = analysis.AlgoDistribution(ctx, s.DB, size, from, to)
	case "pool-share":
		data.Title = "Pool Share"
		points, order, err = analysis.PoolShare(ctx, s.DB, size, from, to, analysis.DefaultTopPools, mappings)
	case "pool-algo-breakdown":
		data.Pool = parsePoolAlgoBreakdownPool(r)
		data.Title = "Pool Algo Breakdown — " + data.Pool
		if !pngOnly {
			data.PoolOptions, err = analysis.PoolOptions(ctx, s.DB, mappings)
			if err != nil {
				log.Printf("server: pool suggestions: %v", err)
			}
		}
		points, order, err = analysis.PoolAlgoBreakdown(ctx, s.DB, size, from, to, mappings, data.Pool)
	case "block-time":
		data.Title = "Block Time"
		rows, err := s.DB.BlockTimeDeltaBuckets(ctx, size, from, to)
		if err != nil {
			return nil, err
		}
		if !pngOnly {
			summary, err := s.DB.BlockTimeSummary(ctx, from, to)
			if err != nil {
				return nil, err
			}
			view := newBlockTimeSummaryView(summary)
			data.Summary = &view
			data.Table = newBlockTimeBucketTableView(rows)
		}
		points = analysis.BlockTimePoints(rows)
		return chartrender.LineChart(p.chartGrid(points), []string{analysis.BlockTimeSeriesName}, data.Title, xLabel, "Seconds")
	case "difficulty":
		data.Title = "Difficulty"
		data.Difficulty = true
		rows, err := s.DB.DifficultyBucketAvg(ctx, size, from, to)
		if err != nil {
			return nil, err
		}
		if !pngOnly {
			data.Table = newDifficultyTable(rows)
		}
		points = analysis.DifficultyPoints(rows)
		return chartrender.LinePanelChart(p.chartGrid(points), analysis.AlgoOrder, "Mean raw target difficulty by algorithm", xLabel, nil)
	case "rewards-by-algo":
		data.Title = "Rewards by Algo"
		data.Rewards = true
		points, order, err = analysis.RewardsByAlgo(ctx, s.DB, size, from, to)
	case "rewards-by-pool":
		data.Title = "Rewards by Pool"
		data.Rewards = true
		points, order, err = analysis.RewardsByPool(ctx, s.DB, size, from, to, analysis.DefaultTopPools, mappings)
	default:
		return nil, fmt.Errorf("unknown report %q", name)
	}
	if err != nil {
		return nil, err
	}
	if !pngOnly {
		if data.Rewards {
			data.Table = newRewardsTableView(points, order)
		} else {
			data.Table = newAnalysisTableView(points, order, true)
		}
	}
	unit := "Blocks"
	if data.Rewards {
		unit = "XTM"
		for _, point := range points {
			for k, v := range point.Series {
				point.Series[k] = v / float64(microMinotariPerXTM)
			}
		}
	}
	return chartrender.StackedAreaChart(p.chartGrid(points), order, data.Title, xLabel, unit)
}
