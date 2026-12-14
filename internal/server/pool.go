package server

import (
	"context"
	"errors"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/poolstats"
)

const poolTimeout = 5 * time.Second
const externalPool = "external_pool"

func (s *Server) registerPoolRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /pool-stats", s.handlePoolStats)
	mux.HandleFunc("GET /api/pool-network", s.handleAPIPoolNetwork)
	mux.HandleFunc("GET /api/pool-blocks", s.handleAPIPoolBlocks)
}

type poolNetworkReport struct {
	Source  string                 `json:"source"`
	Network poolstats.NetworkStats `json:"network"`
}
type poolHistoryReport struct {
	Source string                `json:"source"`
	Blocks []poolstats.PoolBlock `json:"blocks"`
}

func (s *Server) poolNetwork(ctx context.Context) (poolstats.NetworkStats, error) {
	provider, ok := s.PoolStats.(poolstats.NetworkProvider)
	if !ok {
		return poolstats.NetworkStats{}, errors.New("no network report provider")
	}
	return provider.GetNetworkStats(ctx)
}
func (s *Server) poolHistory(ctx context.Context, limit int) ([]poolstats.PoolBlock, error) {
	provider, ok := s.PoolStats.(poolstats.BlockProvider)
	if !ok {
		return nil, errors.New("no block history provider")
	}
	rows, err := provider.GetRecentBlocks(ctx)
	if err != nil {
		return nil, err
	}
	if rows == nil || len(rows) > poolstats.MaxRecentBlocks {
		return nil, errors.New("invalid pool history size")
	}
	return rows[:min(limit, len(rows))], nil
}

func (s *Server) handleAPIPoolNetwork(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.RawQuery != "" {
		writeJSONError(w, http.StatusBadRequest, "pool network does not accept query parameters")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), poolTimeout)
	defer cancel()
	report, err := s.poolNetwork(ctx)
	if err != nil || !report.ExpiresAt.After(time.Now()) {
		writeJSONError(w, http.StatusServiceUnavailable, "external pool network report unavailable")
		return
	}
	writeJSON(w, http.StatusOK, poolNetworkReport{Source: externalPool, Network: report})
}

// Only the presentation limit is configurable. Never forward a caller's
// query to the pool, which may also have private miner endpoints.
func (s *Server) handleAPIPoolBlocks(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	limit := poolstats.MaxRecentBlocks
	if r.URL.RawQuery != "" {
		q, err := url.ParseQuery(r.URL.RawQuery)
		n, parseErr := strconv.ParseUint(q.Get("limit"), 10, 8)
		if err != nil || len(q) != 1 || len(q["limit"]) != 1 || parseErr != nil || n < 1 || n > poolstats.MaxRecentBlocks {
			writeJSONError(w, http.StatusBadRequest, "expected one limit between 1 and 25")
			return
		}
		limit = int(n)
	}
	ctx, cancel := context.WithTimeout(r.Context(), poolTimeout)
	defer cancel()
	rows, err := s.poolHistory(ctx, limit)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "external pool block history unavailable")
		return
	}
	writeJSON(w, http.StatusOK, poolHistoryReport{Source: externalPool, Blocks: rows})
}

type networkView struct{ poolstats.NetworkStats }

func (v networkView) ValueDisplay() string { return formatMicroMinotari(v.Value) }

type poolBlockView struct{ poolstats.PoolBlock }

func (v poolBlockView) ValueDisplay() string { return formatMicroMinotari(v.Value) }

// Only show the source origin. A configured URL can include credentials,
// path tokens and query arguments, which do not belong in a public page.
func poolOrigin(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// None of the three independent responses establishes a chain link.
// Degrade each panel separately and keep old events distinct from stale
// reports. An empty recent page is valid and differs from a failed fetch.
func (s *Server) handlePoolStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	data := struct {
		Disabled bool
		Origin   string
		Stats    *poolStatsView
		Network  *networkView
		Blocks   []poolBlockView
	}{Disabled: s.PoolStats == nil}
	if s.PoolStats != nil {
		data.Origin = poolOrigin(s.PoolStatsBaseURL)
		ctx, cancel := context.WithTimeout(r.Context(), poolTimeout)
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			if v, err := s.PoolStats.GetStats(ctx); err == nil {
				data.Stats = &poolStatsView{v}
			}
		})
		wg.Go(func() {
			if v, err := s.poolNetwork(ctx); err == nil {
				data.Network = &networkView{v}
			}
		})
		wg.Go(func() {
			if rows, err := s.poolHistory(ctx, poolstats.MaxRecentBlocks); err == nil {
				data.Blocks = make([]poolBlockView, len(rows))
				for i, b := range rows {
					data.Blocks[i] = poolBlockView{b}
				}
			}
		})
		wg.Wait()
		if data.Network != nil && !data.Network.ExpiresAt.After(time.Now()) {
			data.Network = nil
		}
	}
	if err := s.poolStatsTmpl.Execute(w, data); err != nil {
		log.Printf("server: render pool stats: %v", err)
	}
}
