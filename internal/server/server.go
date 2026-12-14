// Package server implements a minimal HTTP server (Go's standard net/http +
// html/template) rendering a paginated
// blocks list, a single block detail page (including its per-kernel/per-output
// breakdown), a transaction search page, and a live transaction-state check, reading
// from the same Postgres tables the indexer writes to (plus, for search/tx-state, live
// GRPC calls to the base node via internal/txsearch).
package server

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/go-tari-explorer/internal/analysis"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolstats"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
)

//go:embed templates/*.html
var templateFS embed.FS

// PageSize is the number of blocks returned per page.
const PageSize = 25

// recentBlocksStatsSample is how many of the most-recently-indexed blocks the front
// page's pool/algo-breakdown and avg-difficulty stat cards are computed over (see
// db.RecentBlocksStats) - a real-time, non-bucketed "last N blocks" snapshot, as
// opposed to the historical, height-bucketed /analysis charts.
const recentBlocksStatsSample = 100

// microMinotariPerXTM is the conversion factor for displaying kernel fees (stored as
// raw MicroMinotari, matching the wire type) as human-readable XTM.
const microMinotariPerXTM = 1_000_000

// funcs is the html/template FuncMap shared by every parsed template.
var funcs = template.FuncMap{
	"sub":          func(a, b int) int { return a - b },
	"humanize":     func(n int64) string { return humanizeInt(n) },
	"humanizeUint": humanizeUint,
	"paymentTime": func(seconds uint64) string {
		return time.Unix(int64(seconds), 0).UTC().Format("2006-01-02 15:04:05 UTC")
	},
}

// Server holds the dependencies needed to serve HTTP requests.
type Server struct {
	DB        *db.DB
	PoolStats poolstats.PoolStatsProvider
	Search    *txsearch.Searcher // nil-safe: a nil Searcher makes /search and /tx-state report "not configured" rather than panicking
	// Node is the live base-node GRPC client backing /mempool's live tx list/stats
	// and the front page's live mempool-stats panel. nil-safe exactly like Search
	// above - a nil Node makes those degrade to an "unavailable" message rather than
	// panicking/500ing; it is deliberately the *same* client instance Search's
	// Searcher.Node wraps (see cmd/server/main.go), not a second dialed connection.
	Node *nodeclient.Client
	// PoolStatsBaseURL is displayed on the pool-stats page as a "source" attribution -
	// purely informational, not used for any request.
	PoolStatsBaseURL   string
	listTmpl           *template.Template
	detailTmpl         *template.Template
	rowsTmpl           *template.Template
	poolStatsTmpl      *template.Template
	analysisIndexTmpl  *template.Template
	analysisViewTmpl   *template.Template
	searchTmpl         *template.Template
	txStateTmpl        *template.Template
	mempoolTmpl        *template.Template
	mempoolHistoryTmpl *template.Template
	// apiDocsTmpl is a standalone page (Swagger UI's own layout would clash with
	// layout.html's blocks-list page, so this is parsed on its own,
	// not layered on top of layout.html like every other *Tmpl field above) - see
	// templates/api_docs.html's own doc comment and handleAPIDocs in api.go.
	apiDocsTmpl *template.Template
	// Shared by the homepage, tip, lookup and mempool routes.
	searchRateLimiter *ipRateLimiter
}

// New parses the embedded templates and constructs a Server. Returns an error if the
// templates fail to parse (a build-time programming error, not a runtime/request error).
// searcher may be nil (e.g. no base-node hosts configured for search) - /search and
// /tx-state still render, reporting search as unavailable rather than 500ing. node may
// also be nil (same "no base-node hosts configured" case) - /mempool and the front
// page's mempool-stats panel degrade to an "unavailable" message rather than 500ing.
// node is deliberately expected to be the *same* *nodeclient.Client instance passed
// into searcher (via txsearch.New), not a second dialed connection - see
// cmd/server/main.go.
func New(database *db.DB, poolStatsProvider poolstats.PoolStatsProvider, poolStatsBaseURL string, searcher *txsearch.Searcher, node *nodeclient.Client) (*Server, error) {
	listTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/blocks_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse blocks list templates: %w", err)
	}
	detailTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/block_detail.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse block detail templates: %w", err)
	}
	rowsTmpl, err := template.New("rows-only").Funcs(funcs).ParseFS(templateFS, "templates/blocks_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse rows template: %w", err)
	}
	poolStatsTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/pool_stats.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse pool stats template: %w", err)
	}
	analysisIndexTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/analysis.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse analysis index template: %w", err)
	}
	analysisViewTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/analysis_view.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse analysis view template: %w", err)
	}
	searchTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/search_result.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse search result template: %w", err)
	}
	txStateTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/tx_state.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse tx state template: %w", err)
	}
	mempoolTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/mempool.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse mempool template: %w", err)
	}
	mempoolHistoryTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/mempool_history.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse mempool history template: %w", err)
	}
	apiDocsTmpl, err := template.New("api_docs.html").Funcs(funcs).ParseFS(templateFS, "templates/api_docs.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse api docs template: %w", err)
	}
	return &Server{
		DB:                 database,
		PoolStats:          poolStatsProvider,
		Search:             searcher,
		Node:               node,
		PoolStatsBaseURL:   poolStatsBaseURL,
		listTmpl:           listTmpl,
		detailTmpl:         detailTmpl,
		rowsTmpl:           rowsTmpl,
		poolStatsTmpl:      poolStatsTmpl,
		analysisIndexTmpl:  analysisIndexTmpl,
		analysisViewTmpl:   analysisViewTmpl,
		searchTmpl:         searchTmpl,
		txStateTmpl:        txStateTmpl,
		mempoolTmpl:        mempoolTmpl,
		mempoolHistoryTmpl: mempoolHistoryTmpl,
		apiDocsTmpl:        apiDocsTmpl,
		searchRateLimiter:  newIPRateLimiter(defaultRateLimitPerSecond, defaultRateLimitBurst),
	}, nil
}

// Handler uses the same per-client budget for live RPCs across HTML and
// JSON, including the mempool history handlers. Cached pool data and
// indexed charts have separate request paths.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		pageError(w, r, "This page does not exist.", http.StatusNotFound)
	})
	// Older pages read only the indexed rows. Only the first page fetches
	// live mempool data and consumes the live request budget.
	home := s.searchRateLimiter.rateLimitMiddleware(s.handleBlocksList)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("before") != "" {
			s.handleBlocksList(w, r)
			return
		}
		home(w, r)
	})
	mux.HandleFunc("GET /blocks/partial", s.indexed(s.handleBlocksPartial))
	mux.HandleFunc("GET /blocks/{height}", s.indexed(s.handleBlockDetail))
	s.registerPoolRoutes(mux)
	mux.HandleFunc("GET /analysis", s.indexed(s.handleAnalysisIndex))
	for _, name := range []string{"algo-distribution", "pool-share", "pool-algo-breakdown", "block-time", "difficulty", "rewards-by-algo", "rewards-by-pool"} {
		mux.HandleFunc("GET /analysis/"+name, s.indexed(s.handleAnalysisChart))
		mux.HandleFunc("GET /analysis/"+name+".png", s.indexed(s.handleAnalysisChart))
	}
	mux.HandleFunc("GET /search", s.searchRateLimiter.rateLimitMiddleware(s.handleSearch))
	mux.HandleFunc("GET /tx-state", s.searchRateLimiter.rateLimitMiddleware(s.handleTxState))
	mux.HandleFunc("GET /mempool", s.searchRateLimiter.rateLimitMiddleware(s.handleMempool))
	mux.HandleFunc("GET /mempool/history", s.searchRateLimiter.rateLimitMiddleware(s.handleMempoolHistory))
	mux.HandleFunc("GET /mempool/history.png", s.handleMempoolHistoryPNG)

	s.registerLiveAPI(mux)
	mux.HandleFunc("GET /api/blocks", s.indexed(s.handleAPIBlocks))
	mux.HandleFunc("GET /api/blocks/{height}", s.indexed(s.handleAPIBlockDetail))
	mux.HandleFunc("GET /api/pool-stats", s.handleAPIPoolStats)
	mux.HandleFunc("GET /api/analysis/algo-distribution", s.indexed(s.handleAPIAnalysisAlgoDistribution))
	mux.HandleFunc("GET /api/analysis/pool-share", s.indexed(s.handleAPIAnalysisPoolShare))
	mux.HandleFunc("GET /api/analysis/pool-algo-breakdown", s.indexed(s.handleAPIAnalysisPoolAlgoBreakdown))
	mux.HandleFunc("GET /api/analysis/block-time", s.indexed(s.handleAPIAnalysisBlockTime))
	mux.HandleFunc("GET /api/analysis/difficulty", s.indexed(s.handleAPIAnalysisDifficulty))
	mux.HandleFunc("GET /api/analysis/rewards-by-algo", s.indexed(s.handleAPIAnalysisRewardsByAlgo))
	mux.HandleFunc("GET /api/analysis/rewards-by-pool", s.indexed(s.handleAPIAnalysisRewardsByPool))
	mux.HandleFunc("GET /api/tip-info", s.searchRateLimiter.rateLimitMiddleware(s.handleAPITipInfo))
	mux.HandleFunc("GET /api/health", s.handleAPIHealth)

	// Serve the embedded OpenAPI specification and its Swagger UI.
	mux.HandleFunc("GET /api/spec", s.handleAPISpec)
	mux.HandleFunc("GET /api/docs", s.handleAPIDocs)
	mux.HandleFunc("GET /api/ready", s.handleReady)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /api/", func(w http.ResponseWriter, r *http.Request) { writeJSONError(w, 404, "unknown API endpoint") })
	return mux
}

// blockView adapts db.Block for template rendering (human-friendly timestamp, pool
// display string/CSS class) without leaking presentation concerns into the db package.
type blockView struct {
	db.Block
}

func (b blockView) TimeString() string {
	return time.Unix(b.Timestamp, 0).UTC().Format("2006-01-02 15:04:05 UTC")
}

func (b blockView) RawTarget() string {
	if b.Difficulty == 0 {
		return "not yet captured"
	}
	return humanizeUint(b.Difficulty)
}
func (b blockView) RewardDisplay() string {
	if b.RewardMicroMinotari == 0 {
		return "not yet captured"
	}
	return formatMicroMinotari(b.RewardMicroMinotari)
}
func (b blockView) PoolDisplay() string {
	if b.PoolTag == nil || *b.PoolTag == "" {
		return "unknown"
	}
	return *b.PoolTag
}

func (b blockView) PoolCSSClass() string {
	if b.PoolTag == nil || *b.PoolTag == "" {
		return "pool-unknown"
	}
	switch poolattr.CanonicalTag(*b.PoolTag) {
	case "Jagtech", "SupportXTM":
		return "pool-own"
	}
	return "pool-external"
}

// AdjustedDifficultyDisplay renders b.AdjustedDifficulty (the TIP-RFC-MT-0004
// backoff-adjusted "real" target difficulty this block's proof of work actually had
// to beat - see migrations/0010_adjusted_difficulty.up.sql) with the same
// comma-grouped formatting humanizeInt gives every other difficulty display, or the
// explicit string "not yet captured" when it's NULL (not yet backfilled/indexed with
// this field, or the configured base-node host predates the adjusted_difficulty proto
// field) - never a bare/blank 0, which would be indistinguishable from a genuinely
// zero (impossible in practice, but not this method's job to assume) captured value.
func (b blockView) AdjustedDifficultyDisplay() string {
	if b.AdjustedDifficulty == nil {
		return "not yet captured"
	}
	return humanizeUint(*b.AdjustedDifficulty)
}

// AchievedDifficultyDisplay renders b.AchievedDifficulty (the REAL proof-of-work
// difficulty this block's miner actually achieved - see
// migrations/0011_achieved_difficulty.up.sql) with the same comma-grouped formatting
// humanizeInt gives every other difficulty display, or the explicit string
// "not yet captured" when it's NULL (not yet backfilled/indexed with this field, or
// the GetHeaderByHash lookup for this block's hash failed at index time) - never a
// bare/blank 0, which would be indistinguishable from a genuinely zero (vanishingly
// unlikely in practice, but not this method's job to assume impossible) captured
// value. Mirrors AdjustedDifficultyDisplay's exact logic/wording one column over.
func (b blockView) AchievedDifficultyDisplay() string {
	if b.AchievedDifficulty == nil {
		return "not yet captured"
	}
	return humanizeUint(*b.AchievedDifficulty)
}

func toBlockViews(blocks []db.Block) []blockView {
	out := make([]blockView, len(blocks))
	for i, b := range blocks {
		out[i] = blockView{b}
	}
	return out
}

// recentBlocksStatsView adapts db.RecentBlocksStats for template rendering - see
// db.RecentBlocksStats and handleBlocksList below.
type recentBlocksStatsView struct {
	db.RecentBlocksStats
}

// algoGlanceRow places a recent sample, a fresh next-block template and
// the most recent canonical block for one algorithm on the same row.
type algoGlanceRow struct {
	Algo                     string
	Count                    int64
	CountDisplay             string
	AvgDifficultyDisplay     string
	CurrentDifficultyDisplay string

	LastMinedDifficultyDisplay         string
	LastMinedAdjustedDifficultyDisplay string
}

// newAlgoGlanceRows always lists all supported algorithms. A zero count
// is meaningful. A missing mean, target or adjustment is displayed as a dash.
// Last-mined data comes from the index even if the history poller is down.
func newAlgoGlanceRows(algos []db.AlgoCountRow, templateSnapshots []db.TemplateDifficultySnapshot, lastMined []db.DifficultySnapshot) []algoGlanceRow {
	countByAlgo := make(map[string]db.AlgoCountRow, len(algos))
	for _, a := range algos {
		countByAlgo[a.Algo] = a
	}
	diffByAlgo := make(map[string]db.TemplateDifficultySnapshot, len(templateSnapshots))
	for _, s := range templateSnapshots {
		diffByAlgo[s.Algo] = s
	}
	lastMinedByAlgo := make(map[string]db.DifficultySnapshot, len(lastMined))
	for _, s := range lastMined {
		lastMinedByAlgo[s.Algo] = s
	}

	out := make([]algoGlanceRow, 0, len(analysis.AlgoOrder))
	for _, algo := range analysis.AlgoOrder {
		row := algoGlanceRow{
			Algo:                               algo,
			AvgDifficultyDisplay:               "—",
			CurrentDifficultyDisplay:           "—",
			LastMinedDifficultyDisplay:         "—",
			LastMinedAdjustedDifficultyDisplay: "—",
		}
		if a, ok := countByAlgo[algo]; ok {
			row.Count = a.Count
			if a.AvgDifficultyDecimal != nil {
				row.AvgDifficultyDisplay = groupedMean(*a.AvgDifficultyDecimal)
			} else if a.AvgDifficulty > 0 {
				row.AvgDifficultyDisplay = humanizeFloat(a.AvgDifficulty, 2)
			}
		}
		if s, ok := diffByAlgo[algo]; ok {
			row.CurrentDifficultyDisplay = humanizeUint(s.TargetDifficulty)
		}
		if lm, ok := lastMinedByAlgo[algo]; ok {
			if lm.Difficulty > 0 {
				row.LastMinedDifficultyDisplay = humanizeUint(lm.Difficulty)
			}
			if lm.AdjustedDifficulty != nil {
				row.LastMinedAdjustedDifficultyDisplay = humanizeUint(*lm.AdjustedDifficulty)
			}
		}
		row.CountDisplay = humanizeInt(row.Count)
		out = append(out, row)
	}
	return out
}

// The block list, current targets and recent aggregates use one SQL
// snapshot. The live mempool summary is observed separately after release.
func (s *Server) handleBlocksList(w http.ResponseWriter, r *http.Request) {
	before, q, err := blockCursor(r)
	if err != nil {
		pageError(w, r, "invalid before parameter", 400)
		return
	}
	historical := q.Has("before")
	data := struct {
		Blocks      blockPage
		Historical  bool
		NewerBefore uint64
		coverageView
		RecentStats       recentBlocksStatsView
		RecentStatsError  string
		MempoolStats      *mempoolStatsView
		MempoolStatsError string
		MempoolRecordedAt *time.Time
		AlgoGlance        []algoGlanceRow
	}{}
	if s.DB == nil {
		unavailable(w, r)
		return
	}
	st, err := s.loadIndex(r.Context(), func(ctx context.Context, st db.ChainState) error {
		blocks, err := s.listedBlocks(ctx, st, before, PageSize+1)
		if err != nil {
			return err
		}
		data.Blocks = paginate(blocks)
		if historical {
			data.Historical = true
			// At or above the newest page, the latest-blocks link suffices.
			if len(blocks) > 0 && st.Height > blocks[0].Height+PageSize {
				data.NewerBefore = blocks[0].Height + PageSize + 1
			}
			return nil
		}

		if st.Initialized && st.Height-st.Start+1 > uint64(len(blocks)) {
			first := st.Height + 1 - min(st.Height-st.Start+1, uint64(recentBlocksStatsSample))
			if err := s.DB.CheckHeaderSpan(ctx, st, first, st.Height); err != nil {
				return err
			}
		}
		recentStats, err := s.DB.RecentBlocksStats(ctx, recentBlocksStatsSample, analysis.DefaultPoolTagMappings)
		if err != nil {
			log.Printf("server: recent blocks stats: %v", err)
			data.RecentStatsError = "unable to load recent-blocks stats"
		} else {
			data.RecentStats = recentBlocksStatsView{recentStats}
		}

		var currentDiff []db.TemplateDifficultySnapshot
		if len(blocks) > 0 {
			currentDiff, err = s.DB.CurrentTemplates(ctx, blocks[0].Height, blocks[0].Hash, time.Now().Add(-15*time.Second))
			if err != nil {
				log.Printf("server: template snapshots: %v", err)
			}
		}
		mined, err := s.DB.CurrentDifficultyPerAlgo(ctx)
		if err != nil {
			log.Printf("server: last mined: %v", err)
		}
		var last []db.DifficultySnapshot
		for _, v := range mined {
			last = append(last, db.DifficultySnapshot{Algo: v.Algo, Height: v.Height, Difficulty: v.Difficulty, AdjustedDifficulty: v.AdjustedDifficulty})
		}
		data.AlgoGlance = newAlgoGlanceRows(recentStats.Algos, currentDiff, last)
		return nil
	})
	if err == nil || st.Quarantined {
		setCoverage(w, st)
		data.coverageView = responseCoverage(w, st)
	}
	if err != nil {
		unavailable(w, r)
		return
	}
	if !historical && s.Node == nil {
		data.MempoolStatsError = "mempool stats unavailable: no base-node GRPC host configured"
	} else if !historical {
		ctx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
		defer cancel()
		stats, err := s.Node.GetMempoolStats(ctx)
		if err != nil {
			log.Printf("server: front page mempool stats: %v", err)
			data.MempoolStatsError = "Live mempool stats unavailable"
			data.MempoolStats, data.MempoolRecordedAt = s.recordedMempoolStats(r.Context())
		} else {
			v := newMempoolStatsView(stats)
			data.MempoolStats = &v
		}
	}

	if err := s.listTmpl.Execute(w, data); err != nil {
		log.Printf("server: render blocks list: %v", err)
	}
}

// blockPage is also used by clients of the legacy rows-only endpoint.
type blockPage struct {
	Rows []blockView
	More bool
}

func paginate(rows []db.Block) blockPage {
	more := len(rows) > PageSize
	if more {
		rows = rows[:PageSize]
	}
	return blockPage{toBlockViews(rows), more}
}

func (s *Server) handleBlocksPartial(w http.ResponseWriter, r *http.Request) {
	before, q, err := blockCursor(r)
	if err != nil || !q.Has("before") {
		pageError(w, r, "invalid before parameter", http.StatusBadRequest)
		return
	}
	// Do not let browsers with the old layout append a second snapshot
	// to one that may now be stale or on a different branch.
	w.Header().Add("Vary", "HX-Request")
	if r.Header.Get("HX-Request") == "true" {
		w.Header().Set("HX-Redirect", "/?before="+strconv.FormatInt(before, 10))
		return
	}
	if s.DB == nil {
		unavailable(w, r)
		return
	}
	blocks, err := s.listedBlocks(r.Context(), requestState(r), before, PageSize+1)
	if err != nil {
		unavailable(w, r)
		log.Printf("server: list blocks partial: %v", err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.rowsTmpl.ExecuteTemplate(w, "partial", paginate(blocks)); err != nil {
		log.Printf("server: render blocks partial: %v", err)
	}
}

// poolStatsView adapts poolstats.PoolStats for template rendering (human-friendly
// hash-rate/timestamp formatting), keeping presentation concerns out of the poolstats
// package itself.
type poolStatsView struct {
	poolstats.PoolStats
}

// HashRateDisplay formats HashRate with a H/s/KH/s/MH/s/GH/s suffix.
func (v poolStatsView) HashRateDisplay() string {
	return formatHashRate(v.HashRate)
}

// TotalHashesDisplay formats TotalHashes with comma thousands-separators.
func (v poolStatsView) TotalHashesDisplay() string {
	return humanizeInt(v.TotalHashes)
}

// RoundHashesDisplay formats RoundHashes with comma thousands-separators.
func (v poolStatsView) RoundHashesDisplay() string {
	return humanizeInt(v.RoundHashes)
}

// TotalBlocksFoundDisplay formats TotalBlocksFound with comma thousands-separators.
func (v poolStatsView) TotalBlocksFoundDisplay() string {
	return humanizeInt(v.TotalBlocksFound)
}

func formatHashRate(hashRate int64) string {
	const unit = 1000.0
	rate := float64(hashRate)
	if rate < unit {
		return fmt.Sprintf("%d H/s", hashRate)
	}
	units := []string{"KH/s", "MH/s", "GH/s", "TH/s"}
	div, exp := unit, 0
	for r := rate / unit; r >= unit && exp < len(units)-1; r /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %s", rate/div, units[exp])
}

// LastBlockFoundTimeDisplay formats LastBlockFoundTime as a human-readable UTC
// timestamp, or "never" if unset.
func (v poolStatsView) LastBlockFoundTimeDisplay() string {
	if v.LastBlockFoundTime == 0 {
		return "never"
	}
	return time.Unix(v.LastBlockFoundTime, 0).UTC().Format("2006-01-02 15:04:05 UTC")
}

// LastPaymentDisplay formats LastPayment as a human-readable UTC timestamp, or "never"
// if unset.
func (v poolStatsView) LastPaymentDisplay() string {
	if v.LastPayment == 0 {
		return "never"
	}
	return time.Unix(v.LastPayment, 0).UTC().Format("2006-01-02 15:04:05 UTC")
}

func (s *Server) handleBlockDetail(w http.ResponseWriter, r *http.Request) {
	heightStr := r.PathValue("height")
	height, err := strconv.ParseUint(heightStr, 10, 63)
	if err != nil {
		pageError(w, r, "invalid block height", http.StatusBadRequest)
		return
	}
	detail, err := s.indexedDetail(r, height)
	block := detail.Block
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			pageError(w, r, "No block was found at this height in the index.", http.StatusNotFound)
			return
		}
		unavailable(w, r)
		log.Printf("server: get block %d: %v", height, err)
		return
	}
	var prevHeight *uint64
	if block.Height > 0 && block.Height > requestState(r).Start {
		parent := block.Height - 1
		prevHeight = &parent
	}

	kernels, outputs := detail.Kernels, detail.Outputs
	data := struct {
		coverageView
		CanCheckTx bool
		Block      blockView
		PrevHeight *uint64
		Kernels    []kernelView
		Outputs    []outputView
	}{
		coverageView: responseCoverage(w, requestState(r)),
		CanCheckTx:   s.Search != nil && s.Search.Node != nil,
		Block:        blockView{block},
		PrevHeight:   prevHeight,
		Kernels:      toKernelViews(kernels),
		Outputs:      toOutputViews(outputs),
	}
	if err := s.detailTmpl.Execute(w, data); err != nil {
		log.Printf("server: render block detail: %v", err)
	}
}

// kernelView adapts db.Kernel for template rendering (human-readable fee, truncated
// hex for the excess signature).
type kernelView struct {
	db.Kernel
}

// FeeXTM renders Fee (stored raw, in MicroMinotari) as XTM with up to 6 decimal places.
func (k kernelView) FeeXTM() string {
	return formatMicroMinotari(k.Fee)
}

// ExcessSigHex renders the full public_nonce+signature pair as a single hex string -
// the same 128-char shape /search and /tx-state expect, so this can double as a
// ready-to-copy/search value.
func (k kernelView) ExcessSigHex() string {
	return fmt.Sprintf("%x%x", k.ExcessSigNonce, k.ExcessSigSignature)
}

// ExcessSigHexShort renders a truncated (head...tail) version of ExcessSigHex for
// compact table display.
func (k kernelView) ExcessSigHexShort() string {
	return truncateHex(k.ExcessSigHex())
}

func toKernelViews(kernels []db.Kernel) []kernelView {
	out := make([]kernelView, len(kernels))
	for i, k := range kernels {
		out[i] = kernelView{k}
	}
	return out
}

// Raw IDs from Tari v6.3 transaction_components/output_type.rs. The
// generated gRPC enum still stops at the deprecated code template ID.
var outputTypeNames = map[uint32]string{
	0: "STANDARD",
	1: "COINBASE",
	2: "BURN",
	3: "VALIDATOR_NODE_REGISTRATION",
	4: "CODE_TEMPLATE_REGISTRATION",
	5: "SIDECHAIN_CHECKPOINT",
	6: "SIDECHAIN_PROOF",
	7: "VALIDATOR_NODE_EXIT",
}

// outputView adapts db.Output for template rendering (output type as a human string,
// sanitized coinbase extra, truncated commitment hex).
type outputView struct {
	db.Output
}

// OutputTypeDisplay renders OutputType as its human name, or the raw number if unknown.
func (o outputView) OutputTypeDisplay() string {
	if name, ok := outputTypeNames[o.OutputType]; ok {
		return name
	}
	return fmt.Sprintf("UNKNOWN(%d)", o.OutputType)
}

// CoinbaseExtraDisplay renders CoinbaseExtra as printable-sanitized text, or "-" when
// empty (most non-coinbase outputs). This is read-only display - the actual
// pool-tagging logic that also reads this field lives in internal/poolattr and isn't
// duplicated here.
func (o outputView) CoinbaseExtraDisplay() string {
	if len(o.CoinbaseExtra) == 0 {
		return "-"
	}
	return sanitizePrintable(o.CoinbaseExtra)
}

// CommitmentHex renders the full commitment hex - the same value /search expects, so
// this can double as a ready-to-copy/search value.
func (o outputView) CommitmentHex() string {
	return fmt.Sprintf("%x", o.Commitment)
}

// CommitmentHexShort renders a truncated (head...tail) version of CommitmentHex for
// compact table display.
func (o outputView) CommitmentHexShort() string {
	return truncateHex(o.CommitmentHex())
}

func toOutputViews(outputs []db.Output) []outputView {
	out := make([]outputView, len(outputs))
	for i, o := range outputs {
		out[i] = outputView{o}
	}
	return out
}

// formatMicroMinotari renders a raw MicroMinotari amount as XTM, comma-grouping the
// integer part (same convention as humanizeFloat/groupDigits elsewhere in this
// package) and trimming trailing zeros after the decimal point (but always leaving
// at least "X.0").
func formatMicroMinotari(microMinotari uint64) string {
	s := fmt.Sprintf("%d.%06d", microMinotari/microMinotariPerXTM, microMinotari%microMinotariPerXTM)
	s = strings.TrimRight(s, "0")
	s = strings.TrimSuffix(s, ".")
	intPart, decPart, hasDec := cutLastDot(s)
	intPart = groupDigits(intPart)
	if hasDec {
		s = intPart + "." + decPart
	} else {
		s = intPart + ".0"
	}
	return s + " XTM"
}

// truncateHex shortens a hex string to a "head...tail" form for compact table display,
// left untouched if it's already short enough to not need it.
func truncateHex(hexStr string) string {
	const headLen, tailLen = 10, 8
	if len(hexStr) <= headLen+tailLen+3 {
		return hexStr
	}
	return hexStr[:headLen] + "..." + hexStr[len(hexStr)-tailLen:]
}

// sanitizePrintable strips non-printable runes for safe, readable display - the same
// filtering rule internal/poolattr.printableOnly uses for its own (unexported, tagging
// -purpose) rendering, reimplemented here as a small display-only helper so this
// package doesn't need to import poolattr just for a byte filter.
func sanitizePrintable(b []byte) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return -1
	}, string(b))
}
