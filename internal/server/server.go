// Package server implements a minimal HTTP server (Go's standard net/http +
// html/template, HTMX for the "load more" pagination interaction) rendering a paginated
// blocks list, a single block detail page (including its per-kernel/per-output
// breakdown), a transaction search page, and a live transaction-state check, reading
// from the same Postgres tables the indexer writes to (plus, for search/tx-state, live
// GRPC calls to the base node via internal/txsearch). No JS framework/build step - HTMX
// is loaded from a CDN script tag in the layout template.
package server

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"log"
	"math"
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

// PageSize is the number of blocks returned per page/HTMX "load more" request.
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
	"indexStatus":  indexStatus,
	"sub":          func(a, b int) int { return a - b },
	"humanize":     func(n int64) string { return humanizeInt(n) },
	"humanizeUint": humanizeUint,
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
	// layout.html's HTMX-driven blocks-list page, so this is parsed on its own,
	// not layered on top of layout.html like every other *Tmpl field above) - see
	// templates/api_docs.html's own doc comment and handleAPIDocs in api.go.
	apiDocsTmpl *template.Template
	// searchRateLimiter is applied (via rateLimitMiddleware, see ratelimit.go) to
	// every route that triggers a live GRPC call out to the operator's own base node
	// per request: /search, /tx-state, /mempool, /mempool/history, and / (the front
	// page now also fetches live mempool stats, see handleBlocksList).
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
		// One rate limiter shared by /search, /tx-state, /mempool, /mempool/history,
		// and / - all of them trigger the same kind of live GRPC call out to the
		// base node (or, for /, a Postgres query plus that same live call for its
		// mempool-stats panel), so they share one per-IP budget rather than each
		// getting their own independent allowance (which would multiply the
		// effective GRPC-call rate a single IP could sustain).
		searchRateLimiter: newIPRateLimiter(defaultRateLimitPerSecond, defaultRateLimitBurst),
	}, nil
}

// Handler builds the top-level http.Handler with all routes registered. Routes that
// trigger a live GRPC call to the operator's configured base node per request
// (/search, /tx-state, /mempool - and, now that it also renders a live mempool-stats
// panel, / itself) are wrapped in s.searchRateLimiter.rateLimitMiddleware - see
// ratelimit.go's doc comment for why. /mempool/history is a Postgres-only read (like
// the /analysis/* pages) but is wrapped anyway per this feature's design: it's a
// child page of /mempool, reachable from it, and keeping the whole /mempool subtree
// under one consistent policy is simpler than explaining why one of its two pages is
// exempt. Its companion /mempool/history.png PNG endpoint is left unwrapped,
// consistent with /analysis/*.png never being wrapped either.
//
// A dedicated /api/* JSON namespace (internal/server/api.go) is registered alongside
// the above HTML+HTMX routes, not merged into them - see that file's package doc
// comment. /api/tip-info joins the same rate-limited set as /search/tx-state/mempool/
// (it triggers the same kind of live per-request base-node GRPC call); every other
// /api/* route is Postgres-only (or, for /api/pool-stats, outbound-HTTP-only) and is
// left unwrapped, mirroring /analysis/*'s own precedent.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.searchRateLimiter.rateLimitMiddleware(s.handleBlocksList))
	mux.HandleFunc("GET /blocks/partial", s.handleBlocksPartial)
	mux.HandleFunc("GET /blocks/{height}", s.handleBlockDetail)
	mux.HandleFunc("GET /pool-stats", s.handlePoolStats)
	mux.HandleFunc("GET /analysis", s.handleAnalysisIndex)
	for _, name := range []string{"algo-distribution", "pool-share", "pool-algo-breakdown", "block-time", "difficulty", "rewards-by-algo", "rewards-by-pool"} {
		mux.HandleFunc("GET /analysis/"+name, s.handleAnalysisChart)
		mux.HandleFunc("GET /analysis/"+name+".png", s.handleAnalysisChart)
	}
	mux.HandleFunc("GET /search", s.searchRateLimiter.rateLimitMiddleware(s.handleSearch))
	mux.HandleFunc("GET /tx-state", s.searchRateLimiter.rateLimitMiddleware(s.handleTxState))
	mux.HandleFunc("GET /mempool", s.searchRateLimiter.rateLimitMiddleware(s.handleMempool))
	mux.HandleFunc("GET /mempool/history", s.searchRateLimiter.rateLimitMiddleware(s.handleMempoolHistory))
	mux.HandleFunc("GET /mempool/history.png", s.handleMempoolHistoryPNG)

	// /api/* - see internal/server/api.go's package doc comment. /api/tip-info is
	// wrapped in s.searchRateLimiter same as /search/tx-state/mempool/ above: it
	// triggers exactly the same kind of live per-request GRPC call out to the
	// operator's configured base node, so it shares that budget rather than getting
	// its own independent allowance. Every other /api/* route below is a Postgres-only
	// (or, for /api/pool-stats, outbound-HTTP-only) read, matching /analysis/*'s own
	// unwrapped precedent.
	mux.HandleFunc("GET /api/blocks", s.handleAPIBlocks)
	mux.HandleFunc("GET /api/blocks/{height}", s.handleAPIBlockDetail)
	mux.HandleFunc("GET /api/pool-stats", s.handleAPIPoolStats)
	mux.HandleFunc("GET /api/analysis/algo-distribution", s.handleAPIAnalysisAlgoDistribution)
	mux.HandleFunc("GET /api/analysis/pool-share", s.handleAPIAnalysisPoolShare)
	mux.HandleFunc("GET /api/analysis/pool-algo-breakdown", s.handleAPIAnalysisPoolAlgoBreakdown)
	mux.HandleFunc("GET /api/analysis/block-time", s.handleAPIAnalysisBlockTime)
	mux.HandleFunc("GET /api/analysis/difficulty", s.handleAPIAnalysisDifficulty)
	mux.HandleFunc("GET /api/analysis/rewards-by-algo", s.handleAPIAnalysisRewardsByAlgo)
	mux.HandleFunc("GET /api/analysis/rewards-by-pool", s.handleAPIAnalysisRewardsByPool)
	mux.HandleFunc("GET /api/tip-info", s.searchRateLimiter.rateLimitMiddleware(s.handleAPITipInfo))
	mux.HandleFunc("GET /api/health", s.handleAPIHealth)

	// OpenAPI 3.0 spec + served Swagger UI - per DISPATCH_BRIEF_OPENAPI.md. /api/spec
	// is Postgres-only-independent (it just serves the embedded docs.OpenAPISpecYAML,
	// see api.go's handleAPISpec), so it's left unwrapped like every other read-only
	// /api/* route above; /api/docs serves a minimal Swagger UI page pointed at it.
	mux.HandleFunc("GET /api/spec", s.handleAPISpec)
	mux.HandleFunc("GET /api/docs", s.handleAPIDocs)
	mux.HandleFunc("GET /api/ready", s.handleReady)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /api/", func(w http.ResponseWriter, r *http.Request) { writeJSONError(w, 404, "unknown API endpoint") })
	return s.withCoverage(mux)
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

// algoGlanceRow is one row of the front page's "At a Glance" Algo breakdown table,
// merging db.RecentBlocksStats' per-algo Count/AvgDifficulty (recentBlocksStatsSample
// window), db.LatestTemplateDifficultySnapshots' live per-algo NEXT-block target
// difficulty, and db.LatestDifficultySnapshots' per-algo ALREADY-MINED
// raw-vs-TIP-004-adjusted difficulty pair into a single row - see
// newAlgoGlanceRows. Plain fields (not embedding+methods like the old
// algoCountRowView) since every *Display field is computed once at merge time, where
// the graceful zero-value/"—" defaults are simplest to apply.
type algoGlanceRow struct {
	Algo                     string
	Count                    int64
	CountDisplay             string
	AvgDifficultyDisplay     string
	CurrentDifficultyDisplay string

	// LastMinedDifficultyDisplay / LastMinedAdjustedDifficultyDisplay are the raw
	// ("recorded") and TIP-004 backoff-adjusted ("real") target difficulty the algo's
	// single most-recently-indexed block actually had, sourced from
	// db.LatestDifficultySnapshots (see newAlgoGlanceRows) - NOT to be confused with
	// CurrentDifficultyDisplay above, which is the forward-looking NEXT block's
	// target straight off the live daemon (db.LatestTemplateDifficultySnapshots).
	// LastMinedAdjustedDifficultyDisplay is "—" (not "0") whenever the underlying
	// adjusted_difficulty is genuinely NULL/missing - either because there's no
	// difficulty_snapshots row at all for this algo yet, or because that row's
	// AdjustedDifficulty hasn't been captured - since a real 0 is never a valid
	// network difficulty and must not be confused with "not yet captured" (see
	// migrations/0010_adjusted_difficulty.up.sql).
	LastMinedDifficultyDisplay         string
	LastMinedAdjustedDifficultyDisplay string
}

// newAlgoGlanceRows merges algos (db.RecentBlocksStats.Algos, the last-N-blocks
// pool/algo-breakdown sample), templateSnapshots (db.LatestTemplateDifficultySnapshots,
// the live per-algo NEXT-block target difficulty, read straight off the base-node
// daemon's block template rather than any already-mined block - see
// db.TemplateDifficultySnapshot's doc comment), and lastMined
// (db.LatestDifficultySnapshots, the raw/adjusted difficulty pair for each algo's
// single most-recently-indexed ALREADY-MINED block - see db.DifficultySnapshot's doc
// comment) into a fixed-shape []algoGlanceRow: always exactly len(analysis.AlgoOrder)
// rows, one per algo, in analysis.AlgoOrder's order (RXM, RXT, C29, SHA3X) regardless
// of what order/subset any input arrived in. An algo missing from algos gets
// Count=0/AvgDifficultyDisplay="0.00"; an algo missing from templateSnapshots gets
// CurrentDifficultyDisplay="0" (pre-existing behavior, unchanged); an algo missing
// from lastMined, or present but with a NULL AdjustedDifficulty, gets
// LastMinedDifficultyDisplay/LastMinedAdjustedDifficultyDisplay="—" - deliberately not
// "0", since unlike the other two defaults this field must never let a genuinely
// missing/NULL value look like a real captured 0 (see algoGlanceRow's doc comment).
// Callers pass nil for any slice (e.g. on a DB-query failure) to degrade every row to
// that input's default rather than omitting the row or erroring. Pure/pass-by-value -
// no DB access - so it's easily unit-tested without a live database.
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
			if a.AvgDifficulty > 0 {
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

// handleBlocksList serves the front page: the paginated blocks table (unchanged from
// before this feature) plus two "at a glance" panels - a last-100-blocks pool/algo
// breakdown (db.RecentBlocksStats, task 5a) whose Algo table also carries a live
// per-algo "current block diff" column (db.LatestTemplateDifficultySnapshots,
// populated by the separate cmd/template-difficulty-poller
// process/internal/templatepoller.Poller - NOT a query run inline on every page
// render - showing the forward-looking NEXT-block target difficulty for the algo's
// most-recently-observed block template, straight off the live base-node daemon,
// distinct from (and not lagged/smoothed like) RecentBlocksStats' AvgDifficulty) and a
// per-algo raw-vs-TIP-004-adjusted pair for the algo's most-recently-MINED block
// (db.LatestDifficultySnapshots, populated by cmd/difficulty-poller -
// internal/difficultypoller.Poller - also not a query run inline here), both merged in
// via newAlgoGlanceRows - and a live mempool-stats summary (task 5b, the same
// GetMempoolStats numbers /mempool shows, condensed). Both panels degrade to an inline
// error message (or, for the difficulty columns specifically, a silent per-algo
// default - see newAlgoGlanceRows) rather than failing the whole page: a query error
// or an unconfigured/failing s.Node is not reason enough to 500 a page whose main
// content (the blocks table) loaded fine.
func (s *Server) handleBlocksList(w http.ResponseWriter, r *http.Request) {
	before := int64(math.MaxInt64)
	if raw := r.URL.Query().Get("before"); raw != "" {
		val, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || val < 0 {
			http.Error(w, "invalid before parameter", 400)
			return
		}
		before = val
	}
	blocks, err := s.DB.ListBlocks(r.Context(), before, PageSize+1)
	if err != nil {
		http.Error(w, "failed to load blocks", http.StatusInternalServerError)
		log.Printf("server: list blocks: %v", err)
		return
	}

	page := paginate(blocks)
	data := struct {
		Blocks            blockPage
		State             db.ChainState
		RecentStats       recentBlocksStatsView
		RecentStatsError  string
		MempoolStats      *mempoolStatsView
		MempoolStatsError string
		AlgoGlance        []algoGlanceRow
	}{Blocks: page, State: requestState(r)}

	recentStats, err := s.DB.RecentBlocksStats(r.Context(), recentBlocksStatsSample, analysis.DefaultPoolTagMappings)
	if err != nil {
		log.Printf("server: recent blocks stats: %v", err)
		data.RecentStatsError = "unable to load recent-blocks stats"
	} else {
		data.RecentStats = recentBlocksStatsView{recentStats}
	}

	var currentDiff []db.TemplateDifficultySnapshot
	if before == math.MaxInt64 && len(blocks) > 0 {
		currentDiff, err = s.DB.CurrentTemplates(r.Context(), blocks[0].Height, blocks[0].Hash, time.Now().Add(-15*time.Second))
		if err != nil {
			log.Printf("server: template snapshots: %v", err)
		}
	}
	mined, err := s.DB.CurrentDifficultyPerAlgo(r.Context())
	if err != nil {
		log.Printf("server: last mined: %v", err)
	}
	var last []db.DifficultySnapshot
	for _, v := range mined {
		last = append(last, db.DifficultySnapshot{Algo: v.Algo, Height: v.Height, Difficulty: v.Difficulty, AdjustedDifficulty: v.AdjustedDifficulty})
	}
	data.AlgoGlance = newAlgoGlanceRows(recentStats.Algos, currentDiff, last)
	if s.Node == nil {
		data.MempoolStatsError = "mempool stats unavailable: no base-node GRPC host configured"
	} else {
		ctx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
		defer cancel()
		stats, err := s.Node.GetMempoolStats(ctx)
		if err != nil {
			log.Printf("server: front page mempool stats: %v", err)
			data.MempoolStatsError = "mempool stats unavailable"
		} else {
			v := newMempoolStatsView(stats)
			data.MempoolStats = &v
		}
	}

	if err := s.listTmpl.Execute(w, data); err != nil {
		log.Printf("server: render blocks list: %v", err)
	}
}

// handleBlocksPartial serves the HTMX "load more" request: the next page of rows
// strictly below ?before=<height>, rendered without the surrounding page layout.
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
	before, err := strconv.ParseInt(r.URL.Query().Get("before"), 10, 64)
	if err != nil {
		http.Error(w, "invalid before parameter", http.StatusBadRequest)
		return
	}
	blocks, err := s.DB.ListBlocks(r.Context(), before, PageSize+1)
	if err != nil {
		http.Error(w, "failed to load blocks", http.StatusInternalServerError)
		log.Printf("server: list blocks partial: %v", err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.rowsTmpl.ExecuteTemplate(w, "rows", paginate(blocks)); err != nil {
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

// handlePoolStats renders the pool-wide stats page via s.PoolStats (a
// poolstats.PoolStatsProvider). If PoolStats is unconfigured (nil), or the fetch
// fails, the page still renders with an inline error message rather than a 500 - a
// pool-backend outage shouldn't be treated as a server error.
func (s *Server) handlePoolStats(w http.ResponseWriter, r *http.Request) {
	data := struct {
		Stats   poolStatsView
		Error   string
		BaseURL string
	}{BaseURL: s.PoolStatsBaseURL}

	if s.PoolStats == nil {
		data.Error = "pool stats provider not configured"
	} else {
		stats, err := s.PoolStats.GetStats(r.Context())
		if err != nil {
			log.Printf("server: get pool stats: %v", err)
			data.Error = "unable to reach pool stats backend"
		} else {
			data.Stats = poolStatsView{stats}
		}
	}

	if err := s.poolStatsTmpl.Execute(w, data); err != nil {
		log.Printf("server: render pool stats: %v", err)
	}
}

func (s *Server) handleBlockDetail(w http.ResponseWriter, r *http.Request) {
	heightStr := r.PathValue("height")
	height, err := strconv.ParseUint(heightStr, 10, 63)
	if err != nil {
		http.Error(w, "invalid block height", http.StatusBadRequest)
		return
	}
	detail, err := s.DB.BlockDetail(r.Context(), height)
	block := detail.Block
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "failed to load block", http.StatusInternalServerError)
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
		Block      blockView
		PrevHeight *uint64
		Kernels    []kernelView
		Outputs    []outputView
	}{
		Block:      blockView{block},
		PrevHeight: prevHeight,
		Kernels:    toKernelViews(kernels),
		Outputs:    toOutputViews(outputs),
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

// outputType names, matching tari_generated.OutputType's four known values by their
// raw wire id. Kept as a small local table (rather than depending on tari_generated
// just for this) since server already receives OutputType as a plain uint32 off
// db.Output.
var outputTypeNames = map[uint32]string{
	0: "STANDARD",
	1: "COINBASE",
	2: "BURN",
	3: "VALIDATOR_NODE_REGISTRATION",
	4: "CODE_TEMPLATE_REGISTRATION",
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

// handleSearch serves GET /search?q=<value>: resolves q via internal/txsearch (indexed
// DB lookup first, live GRPC fallback second - see that package's doc comment) and
// renders either a "found" result linking to the matching block, or a clear
// "not found" state. A missing/blank q renders the bare search form.
func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))

	data := struct {
		Query                                          string
		Searched                                       bool
		Unavailable                                    bool
		Result                                         txsearch.Result
		CanLink, CreationKnown, IndexedOnly, SpendLink bool
		Observed                                       string
		Error                                          string
	}{Query: query}

	if query != "" {
		data.Searched = true
		switch {
		case s.Search == nil:
			data.Unavailable = true
		case !txsearch.ValidQuery(query):
			data.Error = "Enter a 64 or 128 character hexadecimal value."
		default:
			data.IndexedOnly = s.Search.Node == nil
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			result, err := s.Search.Search(ctx, query)
			data.Observed = time.Now().UTC().Format(time.RFC3339)
			switch {
			case errors.Is(err, txsearch.ErrAmbiguous), errors.Is(err, pgx.ErrTooManyRows):
				data.Error = "Multiple results found. Use a more specific identifier."
			case err != nil:
				data.Error = "Search incomplete. A lookup failed. Please try again later."
			default:
				data.Result = result
				data.CreationKnown = result.Source == txsearch.SourceIndexed || result.BlockHash != ""
				matches := func(height uint64, hash string) bool {
					if s.DB == nil || hash == "" || height > math.MaxInt64 {
						return false
					}
					b, err := s.DB.GetBlock(r.Context(), height)
					return err == nil && b.Hash == hash
				}
				data.CanLink = result.Source == txsearch.SourceIndexed || matches(result.BlockHeight, result.BlockHash)
				if ref := result.PaymentReference; ref != nil && ref.GetIsSpent() {
					data.SpendLink = matches(ref.GetSpentHeight(), fmt.Sprintf("%x", ref.GetSpentBlockHash()))
				}
			}
		}
	}

	if err := s.searchTmpl.Execute(w, data); err != nil {
		log.Printf("server: render search: %v", err)
	}
}

// handleTxState serves GET /tx-state?excess_sig=<hex>: a live (never DB-backed) check
// of a kernel's mempool/mined/unknown status via the base node's TransactionState RPC.
// excess_sig must be the full 128-hex-char (public_nonce+signature) form - see
// internal/txsearch's doc comment on why that's the only unambiguous shape for this
// RPC.
func (s *Server) handleTxState(w http.ResponseWriter, r *http.Request) {
	excessSig := strings.TrimSpace(r.URL.Query().Get("excess_sig"))

	data := struct {
		ExcessSig   string
		Checked     bool
		Unavailable bool
		Result      txsearch.TransactionStateResult
		Observed    string
		Error       string
	}{ExcessSig: excessSig}

	if excessSig != "" {
		data.Checked = true
		if s.Search == nil || s.Search.Node == nil {
			data.Unavailable = true
		} else {
			result, err := s.Search.CheckTransactionState(r.Context(), excessSig)
			data.Observed = time.Now().UTC().Format(time.RFC3339)
			if err != nil {
				data.Error = "Transaction state unavailable. Please try again later."
				if !txsearch.ValidQuery(excessSig) || len(strings.TrimPrefix(strings.TrimPrefix(excessSig, "0x"), "0X")) != 128 {
					data.Error = "Enter the full 128 character hexadecimal signature."
				}
			} else {
				data.Result = result
			}
		}
	}

	if err := s.txStateTmpl.Execute(w, data); err != nil {
		log.Printf("server: render tx-state: %v", err)
	}
}
