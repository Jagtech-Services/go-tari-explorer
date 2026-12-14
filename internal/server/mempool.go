// Live mempool results and bounded history from local aggregate snapshots.
package server

import (
	"fmt"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// mempoolStatsView adapts a live tari_generated.MempoolStatsResponse for template
// rendering - shared by /mempool's full stat-grid (handleMempool) and the front
// page's condensed summary (handleBlocksList in server.go), since both show exactly
// the same three aggregate numbers.
type mempoolStatsView struct {
	UnconfirmedTxs    uint64
	ReorgTxs          uint64
	UnconfirmedWeight uint64
}

// UnconfirmedWeightDisplay formats UnconfirmedWeight with comma thousands-separators.
func (v mempoolStatsView) UnconfirmedWeightDisplay() string {
	return groupDigits(strconv.FormatUint(v.UnconfirmedWeight, 10))
}

func newMempoolStatsView(stats *tari_generated.MempoolStatsResponse) mempoolStatsView {
	return mempoolStatsView{
		UnconfirmedTxs:    stats.GetUnconfirmedTxs(),
		ReorgTxs:          stats.GetReorgTxs(),
		UnconfirmedWeight: stats.GetUnconfirmedWeight(),
	}
}

// mempoolTxView adapts one live tari_generated.Transaction (as returned by
// GetMempoolTransactions) for template rendering: a truncated excess-sig hex (from
// its first kernel, matching how a transaction's kernel excess-sig is treated as its
// identifier everywhere else in this server - see kernelView.ExcessSigHex), the total
// fee summed across *all* of its kernels (converted MicroMinotari -> XTM via the same
// formatMicroMinotari helper block_detail.html's kernel table uses), and raw
// input/output/kernel counts.
type mempoolTxView struct {
	ExcessSigHex   string
	ExcessSigShort string
	FeeXTM         string
	InputCount     int
	OutputCount    int
	KernelCount    int
}

// toMempoolTxViews adapts a GetMempoolTransactions result for mempool.html's pending-
// transactions table.
func toMempoolTxViews(txs []*tari_generated.Transaction) []mempoolTxView {
	out := make([]mempoolTxView, len(txs))
	for i, tx := range txs {
		body := tx.GetBody()
		kernels := body.GetKernels()

		var totalFee uint64
		var overflow bool
		var excessSig string
		for k, kernel := range kernels {
			if ^uint64(0)-totalFee < kernel.GetFee() {
				overflow = true
			}
			totalFee += kernel.GetFee()
			if k == 0 {
				if sig := kernel.GetExcessSig(); sig != nil {
					excessSig = fmt.Sprintf("%x%x", sig.GetPublicNonce(), sig.GetSignature())
				}
			}
		}

		fee := formatMicroMinotari(totalFee)
		if overflow {
			fee = "n/a"
		}
		out[i] = mempoolTxView{
			ExcessSigHex:   excessSig,
			ExcessSigShort: truncateHex(excessSig),
			FeeXTM:         fee,
			InputCount:     len(body.GetInputs()),
			OutputCount:    len(body.GetOutputs()),
			KernelCount:    len(kernels),
		}
	}
	return out
}

// mempoolPageData is the template data shape for mempool.html. The tx-list and stats
// sections are independent: TxError/StatsError are set (with the corresponding data
// field left zero) whenever that section's own live GRPC call failed, so one section
// erroring never blanks out the other - see handleMempool's doc comment for why (some
// real base nodes expose GetMempoolStats but reject GetMempoolTransactions with
// PermissionDenied, or vice versa). TxUnavailable/StatsUnavailable are set instead of
// *Error specifically when s.Node is nil (no base-node host configured at all),
// matching /search and /tx-state's existing Unavailable/Error distinction in
// server.go (handleSearch/handleTxState).
type mempoolPageData struct {
	TxUnavailable bool
	TxCount       int
	Txs           []mempoolTxView
	TxError       string

	StatsUnavailable bool
	Stats            *mempoolStatsView
	StatsError       string
}

// handleMempool serves GET /mempool: the live pending-transaction list
// (GetMempoolTransactions) and live aggregate stats (GetMempoolStats), both fetched
// fresh per request - see internal/nodeclient.Client's doc comments on why neither is
// ever answered from the Postgres index (mempool contents are inherently transient).
//
// s.Node == nil (no base-node GRPC host configured) degrades both sections to an
// "unavailable" message rather than a 500, matching /search and /tx-state's existing
// nil-Search convention. When s.Node is configured, the two live calls are still
// independent of each other: GetMempoolTransactions is verified (against the real
// node-pool.tari.jagtech.io:18102) to return PermissionDenied on at least one real
// base node while GetMempoolStats works fine there, so a failure in either call only
// blanks its own section (with an inline error) rather than failing the whole page.
func (s *Server) handleMempool(w http.ResponseWriter, r *http.Request) {
	data := mempoolPageData{}

	if s.Node == nil {
		data.TxUnavailable = true
		data.StatsUnavailable = true
	} else {
		txs, err := s.Node.GetMempoolTransactions(r.Context())
		if err != nil {
			log.Printf("server: mempool transactions: %v", err)
			data.TxError = "unable to load pending transactions from the base node"
		} else {
			data.TxCount = len(txs)
			data.Txs = toMempoolTxViews(txs)
		}

		stats, err := s.Node.GetMempoolStats(r.Context())
		if err != nil {
			log.Printf("server: mempool stats: %v", err)
			data.StatsError = "unable to load mempool stats from the base node"
		} else {
			v := newMempoolStatsView(stats)
			data.Stats = &v
		}
	}

	if err := s.mempoolTmpl.Execute(w, data); err != nil {
		log.Printf("server: render mempool: %v", err)
	}
}

const (
	defaultHistoryWindow = 15 * time.Minute
	maxHistoryWindow     = 24 * time.Hour
)

type mempoolHistoryParams struct{ From, To time.Time }

// A single explicit bound requests a short window adjacent to that bound.
// PostgreSQL stores timestamp precision to the microsecond.
func parseMempoolHistoryParams(r *http.Request, now time.Time) (mempoolHistoryParams, error) {
	var p mempoolHistoryParams
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return p, fmt.Errorf("invalid query parameters")
	}
	for _, v := range []struct {
		name  string
		value *time.Time
	}{{"from", &p.From}, {"to", &p.To}} {
		if !q.Has(v.name) {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, q.Get(v.name))
		if err != nil || len(q[v.name]) != 1 || t.Year() < 1 || t.Year() > 9999 || t.Nanosecond()%1000 != 0 {
			return p, fmt.Errorf("use one RFC3339 timestamp with up to six fractional digits for %s", v.name)
		}
		*v.value = t.UTC()
	}
	if !q.Has("to") {
		p.To = now.UTC().Truncate(time.Microsecond)
		if q.Has("from") {
			p.To = p.From.Add(defaultHistoryWindow)
		}
	}
	if !q.Has("from") {
		p.From = p.To.Add(-defaultHistoryWindow)
	}
	if p.To.Before(p.From) || p.To.Sub(p.From) > maxHistoryWindow || p.From.Year() < 1 || p.To.Year() > 9999 {
		return p, fmt.Errorf("choose a chronological interval of at most 24 hours")
	}
	return p, nil
}

var mempoolHistorySeriesOrder = []string{"Unconfirmed transactions", "Unconfirmed weight", "Reorg transactions"}

func mempoolSnapshotPoints(rows []db.MempoolSnapshot) []chartrender.Point {
	points := make([]chartrender.Point, len(rows))
	if len(rows) == 0 {
		return points
	}
	// Plot elapsed microseconds. Keeping large epoch timestamps out of the
	// float64 coordinate preserves subsecond spacing over the whole window.
	start := rows[0].SnapshotTime
	for i, row := range rows {
		points[i] = chartrender.Point{X: float64(row.SnapshotTime.Sub(start).Microseconds()), Series: map[string]float64{
			mempoolHistorySeriesOrder[0]: float64(row.UnconfirmedTxs),
			mempoolHistorySeriesOrder[1]: float64(row.UnconfirmedWeight),
			mempoolHistorySeriesOrder[2]: float64(row.ReorgTxs),
		}}
	}
	return points
}

func (s *Server) handleMempoolHistory(w http.ResponseWriter, r *http.Request) {
	p, err := parseMempoolHistoryParams(r, time.Now())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	rows, err := s.DB.ListMempoolSnapshotsLimited(r.Context(), &p.From, &p.To, chartrender.MaxPoints+1)
	if err != nil {
		log.Printf("server: mempool history: %v", err)
		http.Error(w, "Unable to load mempool history", http.StatusInternalServerError)
		return
	}
	if len(rows) > chartrender.MaxPoints {
		http.Error(w, fmt.Sprintf("Select a narrower interval with at most %d snapshots", chartrender.MaxPoints), http.StatusBadRequest)
		return
	}
	from, to := p.From.Format(time.RFC3339Nano), p.To.Format(time.RFC3339Nano)
	points := mempoolSnapshotPoints(rows)
	format := func(x float64) string {
		at := rows[0].SnapshotTime.UTC().Add(time.Duration(x) * time.Microsecond)
		return at.Format("15:04:05.999999")
	}
	chart, err := chartrender.LinePanelChart(points, mempoolHistorySeriesOrder, "Mempool history · "+from+" — "+to, "Observation time (UTC)", format)
	if err != nil {
		log.Printf("server: render mempool: %v", err)
		http.Error(w, "Unable to render mempool history", http.StatusInternalServerError)
		return
	}
	if strings.HasSuffix(r.URL.Path, ".png") {
		writePNG(w, chart)
		return
	}
	data := struct {
		ImgSrc   template.URL
		From, To string
		Rows     []db.MempoolSnapshot
	}{embeddedPNG(chart), from, to, rows}
	if err := s.mempoolHistoryTmpl.Execute(w, data); err != nil {
		log.Printf("server: mempool history: %v", err)
	}
}

func (s *Server) handleMempoolHistoryPNG(w http.ResponseWriter, r *http.Request) {
	s.handleMempoolHistory(w, r)
}
