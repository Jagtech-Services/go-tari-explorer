// Live mempool results and bounded history from local aggregate snapshots.
package server

import (
	"context"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// mempoolStatsView holds the three aggregate counters. Only the homepage
// can show a recorded sample, with its own timestamp and explicit warning.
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

// Match the mempool freshness threshold in the alert rules. Fetch only after
// the live call fails, outside the block snapshot and on a separate short budget.
const maxMempoolSampleAge = 90 * time.Second

func (s *Server) recordedMempoolStats(ctx context.Context) (*mempoolStatsView, *time.Time) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	row, err := s.DB.LatestMempoolSnapshot(ctx)
	if err != nil || row == nil {
		return nil, nil
	}
	at := row.SnapshotTime.UTC()
	if age := time.Since(at); age < 0 || age > maxMempoolSampleAge {
		return nil, nil
	}
	return &mempoolStatsView{
		UnconfirmedTxs:    uint64(row.UnconfirmedTxs),
		ReorgTxs:          uint64(row.ReorgTxs),
		UnconfirmedWeight: uint64(row.UnconfirmedWeight),
	}, &at
}

// mempoolTxView adapts one live tari_generated.Transaction (as returned by
// GetMempoolTransactions) for template rendering: a truncated excess-sig hex (from
// its first kernel, matching how a transaction's kernel excess-sig is treated as its
// identifier everywhere else in this server - see kernelView.ExcessSigHex), the total
// fee summed across *all* of its kernels (converted MicroMinotari -> XTM via the same
// formatMicroMinotari helper block_detail.html's kernel table uses), and raw
// input/output/kernel counts.
type mempoolTxView struct {
	ExcessSigHex     string
	ExcessSigShort   string
	FeeXTM           string
	FeeMicroMinotari *uint64
	InputCount       int
	OutputCount      int
	KernelCount      int
}

// toMempoolTxViews adapts a GetMempoolTransactions result for mempool.html's pending-
// transactions table.
func toMempoolTxViews(txs []*tari_generated.Transaction) []mempoolTxView {
	out := make([]mempoolTxView, len(txs))
	for i, tx := range txs {
		body := tx.GetBody()
		kernels := body.GetKernels()

		var totalFee uint64
		feeKnown := len(kernels) > 0
		var excessSig string
		for k, kernel := range kernels {
			if kernel == nil || ^uint64(0)-totalFee < kernel.GetFee() {
				feeKnown = false
			} else {
				totalFee += kernel.GetFee()
			}
			if k == 0 {
				if sig := kernel.GetExcessSig(); len(sig.GetPublicNonce()) == 32 && len(sig.GetSignature()) == 32 {
					excessSig = fmt.Sprintf("%x%x", sig.GetPublicNonce(), sig.GetSignature())
				}
			}
		}

		var amount *uint64
		fee := "n/a"
		if feeKnown {
			amount = &totalFee
			fee = formatMicroMinotari(totalFee)
		}
		out[i] = mempoolTxView{
			ExcessSigHex:     excessSig,
			ExcessSigShort:   truncateHex(excessSig),
			FeeXTM:           fee,
			FeeMicroMinotari: amount,
			InputCount:       len(body.GetInputs()),
			OutputCount:      len(body.GetOutputs()),
			KernelCount:      len(kernels),
		}
	}
	return out
}

// Each section records its own successful completion time. A successful
// empty stream and a failed stream are distinct observations.
type mempoolPageData struct {
	TxUnavailable    bool
	TxCount          int
	Txs              []mempoolTxView
	TxError          string
	TxObserved       *time.Time
	StatsUnavailable bool
	Stats            *mempoolStatsView
	StatsError       string
	StatsObserved    *time.Time
}

func (s *Server) mempool(ctx context.Context) mempoolPageData {
	if s.Node == nil {
		return mempoolPageData{TxUnavailable: true, StatsUnavailable: true}
	}
	ctx, cancel := context.WithTimeout(ctx, liveTimeout)
	defer cancel()
	var data mempoolPageData
	done := make(chan struct{})
	go func() {
		defer close(done)
		txs, err := s.Node.GetMempoolTransactions(ctx)
		if err != nil {
			log.Printf("server: mempool transactions: %v", err)
			data.TxError = "unable to load pending transactions from the base node"
			return
		}
		now := time.Now().UTC()
		data.TxObserved = &now
		data.TxCount = len(txs)
		data.Txs = toMempoolTxViews(txs)
	}()
	stats, err := s.Node.GetMempoolStats(ctx)
	if err != nil {
		log.Printf("server: mempool stats: %v", err)
		data.StatsError = "unable to load mempool stats from the base node"
	} else {
		now := time.Now().UTC()
		data.StatsObserved = &now
		v := newMempoolStatsView(stats)
		data.Stats = &v
	}
	<-done
	return data
}

func (s *Server) handleMempool(w http.ResponseWriter, r *http.Request) {
	data := s.mempool(r.Context())
	if err := s.mempoolTmpl.Execute(w, data); err != nil {
		log.Printf("server: render mempool: %v", err)
	}
}

const (
	defaultHistoryWindow = 15 * time.Minute
	maxHistoryWindow     = 24 * time.Hour
)

type mempoolHistoryParams struct{ From, To time.Time }

// time.Parse alone accepts extra fractional digits and can silently
// truncate them before PostgreSQL sees the requested bound.
var historyTimestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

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
		text := q.Get(v.name)
		t, err := time.Parse(time.RFC3339Nano, text)
		if err != nil || len(q[v.name]) != 1 || !historyTimestamp.MatchString(text) || t.Year() < 1 {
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

func (s *Server) mempoolHistory(r *http.Request) (mempoolHistoryParams, []db.MempoolSnapshot, int, error) {
	p, err := parseMempoolHistoryParams(r, time.Now())
	if err != nil {
		return p, nil, http.StatusBadRequest, err
	}
	if s.DB == nil {
		return p, nil, http.StatusServiceUnavailable, fmt.Errorf("mempool history unavailable")
	}
	ctx, cancel := context.WithTimeout(r.Context(), liveTimeout)
	defer cancel()
	rows, err := s.DB.ListMempoolSnapshotsLimited(ctx, &p.From, &p.To, chartrender.MaxPoints+1)
	if err != nil {
		log.Printf("server: mempool history: %v", err)
		return p, nil, http.StatusServiceUnavailable, fmt.Errorf("mempool history unavailable")
	}
	if len(rows) > chartrender.MaxPoints {
		return p, nil, http.StatusBadRequest, fmt.Errorf("select a narrower interval with at most %d snapshots", chartrender.MaxPoints)
	}
	return p, rows, http.StatusOK, nil
}

func (s *Server) handleMempoolHistory(w http.ResponseWriter, r *http.Request) {
	p, rows, code, err := s.mempoolHistory(r)
	if err != nil {
		pageError(w, r, err.Error(), code)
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
		pageError(w, r, "Unable to render mempool history", http.StatusInternalServerError)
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
