// Package poolstats fetches pool-wide (not per-miner) statistics from a mining pool's
// stats API and exposes them through a small provider interface, so the server package
// never depends directly on any one pool backend's HTTP shape.
//
// The initial (and currently only) implementation, HTTPClient, talks to a nodejs-pool /
// node-cryptonote-pool-derived backend (confirmed live at
// https://pool.rxt.tari.jagtech.io/ as of 2026-08-17) via its plain JSON REST endpoints
// (GET /api/pool/stats, etc). That backend is expected to be rebuilt/replaced over time
// (see the SupportXMR Go-rewrite effort) - callers (internal/server) should depend only
// on the PoolStatsProvider interface below, never on HTTPClient or its request/response
// shapes directly, so swapping the backend implementation later is a drop-in change.
//
// Only /api/pool/stats is fetched for v1. /api/network/stats and /api/pool/blocks are
// deliberately out of scope for now (see README "What's deliberately deferred"). No
// per-miner/per-worker/per-address data is fetched or modeled anywhere in this package -
// Tari is MimbleWimble (no public address model), and no such endpoint is confirmed to
// exist on this backend; don't add one without re-confirming a real endpoint first.
package poolstats

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// DefaultBaseURL is the nodejs-pool instance this explorer points at absent an override.
// Override via the -pool-stats-base-url flag or TARI_EXPLORER_POOL_STATS_BASE_URL env var
// (see internal/config) - never rely on this constant directly in calling code.
const DefaultBaseURL = "https://pool.rxt.tari.jagtech.io"

// defaultTimeout bounds a single GetStats call so a slow/unreachable pool backend can't
// hang a page render indefinitely.
const defaultTimeout = 10 * time.Second

// PoolStats is the explorer's own normalized view of pool-wide statistics, decoupled
// from any one backend's JSON field names/types so a future backend swap doesn't ripple
// into internal/server or its templates.
//
// JSON tags below are consumed by internal/server/api.go's GET /api/pool-stats route,
// which marshals this struct directly rather than going through the HTML-only
// poolStatsView adapter (whose HashRateDisplay()/etc. methods exist purely for template
// display and have no bearing on the JSON API).
type PoolStats struct {
	// HashRate is the pool's current reported hash rate (H/s).
	HashRate int64 `json:"hash_rate"`
	// Miners is the number of currently connected miners.
	Miners int64 `json:"miners"`
	// TotalHashes is the pool's lifetime cumulative hash count.
	TotalHashes int64 `json:"total_hashes"`
	// LastBlockFoundTime is the unix timestamp (seconds) the most recent block was found.
	LastBlockFoundTime int64 `json:"last_block_found_time"`
	// LastBlockFound is the height of the most recently found block.
	LastBlockFound int64 `json:"last_block_found"`
	// TotalBlocksFound is the pool's lifetime count of blocks found.
	TotalBlocksFound int64 `json:"total_blocks_found"`
	// RoundHashes is the cumulative hash count contributed so far in the current round.
	RoundHashes int64 `json:"round_hashes"`
	// TotalMinersPaid is the lifetime amount paid out to miners, if the backend reports
	// one; nil when the backend has no value (observed as JSON null on the live pool).
	TotalMinersPaid *json.Number `json:"total_miners_paid"`
	// TotalPayments is the lifetime count/amount of payments made, if reported; nil when
	// the backend has no value (observed as JSON null on the live pool).
	TotalPayments *json.Number `json:"total_payments"`
	// LastPayment is the unix timestamp (seconds) of the most recent payment run.
	LastPayment int64 `json:"last_payment"`
}

// PoolStatsProvider is the seam between internal/server and whatever pool backend is
// actually in use. internal/server must depend only on this interface, never on
// HTTPClient or any backend-specific type, so a future pool-backend rewrite (e.g. the
// SupportXMR Go-rewrite effort) can be swapped in as a new implementation of this
// interface without touching the server/templates at all.
type PoolStatsProvider interface {
	// GetStats fetches current pool-wide statistics. Returns an error if the backend is
	// unreachable or returns a response this implementation can't parse.
	GetStats(ctx context.Context) (PoolStats, error)
}

// HTTPClient is a PoolStatsProvider backed by a nodejs-pool-derived JSON HTTP API.
type HTTPClient struct {
	baseURL string
	client  *http.Client
}

// NewHTTPClient constructs an HTTPClient against baseURL (no trailing slash required).
// If baseURL is empty, DefaultBaseURL is used. If httpClient is nil, a client with
// defaultTimeout is used.
func NewHTTPClient(baseURL string, httpClient *http.Client) *HTTPClient {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultTimeout}
	}
	return &HTTPClient{baseURL: trimTrailingSlash(baseURL), client: httpClient}
}

func trimTrailingSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}

// poolStatsResponse mirrors the JSON shape of GET /api/pool/stats on the live
// nodejs-pool backend. Kept unexported and package-private on purpose - this is exactly
// the backend-specific shape PoolStats exists to insulate callers from.
type poolStatsResponse struct {
	PoolStatistics struct {
		HashRate           *int64  `json:"hashRate"`
		Miners             *int64  `json:"miners"`
		TotalHashes        *int64  `json:"totalHashes"`
		LastBlockFoundTime *int64  `json:"lastBlockFoundTime"`
		LastBlockFound     *int64  `json:"lastBlockFound"`
		TotalBlocksFound   *int64  `json:"totalBlocksFound"`
		RoundHashes        *int64  `json:"roundHashes"`
		TotalMinersPaid    *amount `json:"totalMinersPaid"`
		TotalPayments      *amount `json:"totalPayments"`
	} `json:"pool_statistics"`
	LastPayment *int64 `json:"last_payment"`
}

// Keep the exact JSON representation of optional amounts, including decimals.
// json.Number alone accepts quoted strings and would mask a schema change.
type amount json.Number

func (a *amount) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || data[0] < '0' || data[0] > '9' {
		return fmt.Errorf("expected a nonnegative JSON number")
	}
	*a = amount(data)
	return nil
}

const (
	maxStatsBytes  = 1 << 20
	maxResponseAge = 5 * time.Minute
	maxClockSkew   = time.Minute
)

// The pool has no sample timestamp. Its most recent payout or block may
// legitimately be old. Only bound the age of the HTTP observation itself.
func checkFreshness(h http.Header, now time.Time) error {
	date, err := http.ParseTime(h.Get("Date"))
	if err != nil || len(h.Values("Date")) != 1 || now.Sub(date) > maxResponseAge || date.Sub(now) > maxClockSkew {
		return fmt.Errorf("poolstats: missing, invalid or stale response date")
	}
	if ages := h.Values("Age"); len(ages) > 0 {
		age, err := strconv.ParseUint(ages[0], 10, 64)
		if err != nil || len(ages) != 1 || age > uint64(maxResponseAge/time.Second) {
			return fmt.Errorf("poolstats: invalid or stale cache age")
		}
	}
	for _, warning := range h.Values("Warning") {
		if strings.HasPrefix(warning, "110 ") || strings.HasPrefix(warning, "111 ") {
			return fmt.Errorf("poolstats: stale cache warning")
		}
	}
	return nil
}

// GetStats fetches and normalizes GET {baseURL}/api/pool/stats.
func (c *HTTPClient) GetStats(ctx context.Context) (PoolStats, error) {
	url := c.baseURL + "/api/pool/stats"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return PoolStats{}, fmt.Errorf("poolstats: build request: %w", err)
	}
	req.Header.Set("Cache-Control", "no-cache")
	resp, err := c.client.Do(req)
	if err != nil {
		return PoolStats{}, fmt.Errorf("poolstats: fetch %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return PoolStats{}, fmt.Errorf("poolstats: fetch %s: unexpected status %d", url, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxStatsBytes+1))
	if err != nil {
		return PoolStats{}, fmt.Errorf("poolstats: read: %w", err)
	}
	if len(body) > maxStatsBytes {
		return PoolStats{}, fmt.Errorf("poolstats: response exceeds %d bytes", maxStatsBytes)
	}
	now := time.Now()
	if err := checkFreshness(resp.Header, now); err != nil {
		return PoolStats{}, err
	}
	var parsed poolStatsResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return PoolStats{}, fmt.Errorf("poolstats: decode: %w", err)
	}
	p := parsed.PoolStatistics
	// Pointer fields distinguish a valid zero from absent or null data.
	for name, v := range map[string]*int64{
		"hashRate": p.HashRate, "miners": p.Miners, "totalHashes": p.TotalHashes,
		"lastBlockFoundTime": p.LastBlockFoundTime, "lastBlockFound": p.LastBlockFound,
		"totalBlocksFound": p.TotalBlocksFound, "roundHashes": p.RoundHashes,
		"last_payment": parsed.LastPayment,
	} {
		if v == nil || *v < 0 {
			return PoolStats{}, fmt.Errorf("poolstats: missing or invalid %s", name)
		}
	}
	// Both events happened in the past. This also rejects millisecond timestamps.
	latest := now.Add(maxClockSkew).Unix()
	if *p.LastBlockFoundTime > latest || *parsed.LastPayment > latest {
		return PoolStats{}, fmt.Errorf("poolstats: event timestamps must be past Unix seconds")
	}
	return PoolStats{
		HashRate: *p.HashRate, Miners: *p.Miners, TotalHashes: *p.TotalHashes,
		LastBlockFoundTime: *p.LastBlockFoundTime, LastBlockFound: *p.LastBlockFound,
		TotalBlocksFound: *p.TotalBlocksFound, RoundHashes: *p.RoundHashes,
		TotalMinersPaid: (*json.Number)(p.TotalMinersPaid), TotalPayments: (*json.Number)(p.TotalPayments),
		LastPayment: *parsed.LastPayment,
	}, nil
}

// compile-time assertion that HTTPClient satisfies PoolStatsProvider.
var _ PoolStatsProvider = (*HTTPClient)(nil)
