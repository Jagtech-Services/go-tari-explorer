package poolstats

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The configured pool's default history is a single recent page. Neither
// the page nor the reported network tip establishes local chain membership.
const MaxRecentBlocks = 25

// A network tip contains the block's own timestamp. Tari v6.3.0 accepts
// public headers up to 540 seconds ahead. This does not extend the HTTP
// delivery, cache expiry or history event clock tolerances.
const headerFutureLimit = 540 * time.Second

// NetworkProvider and BlockProvider are optional capabilities, so an
// installation that serves only the original counters still works.
type NetworkProvider interface {
	GetNetworkStats(context.Context) (NetworkStats, error)
}
type BlockProvider interface {
	GetRecentBlocks(context.Context) ([]PoolBlock, error)
}

// All wide numbers are decimal strings on the public JSON API.
type NetworkStats struct {
	Height     uint64    `json:"height,string"`
	Hash       string    `json:"hash"`
	Difficulty uint64    `json:"difficulty,string"`
	Value      uint64    `json:"value_micro_minotari,string"`
	Timestamp  time.Time `json:"timestamp"`
	ExpiresAt  time.Time `json:"expires_at"`
}

type PoolBlock struct {
	Height     uint64    `json:"height,string"`
	Hash       string    `json:"hash"`
	Difficulty uint64    `json:"difficulty,string"`
	Value      uint64    `json:"value_micro_minotari,string"`
	Timestamp  time.Time `json:"timestamp"`
	Shares     uint64    `json:"shares,string"`
	Mode       string    `json:"pool_type"`
	Valid      bool      `json:"valid"`
	Unlocked   bool      `json:"unlocked"`
}

func validHash(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}

// GetNetworkStats handles the two different clocks in the aggregate report.
// ts is a block timestamp in seconds. expiry is the pool's cache deadline
// in milliseconds. A recently served HTTP response can still have expired.
func (c *HTTPClient) GetNetworkStats(ctx context.Context) (NetworkStats, error) {
	var report struct {
		Height     *uint64 `json:"height"`
		Hash       string  `json:"hash"`
		Difficulty *uint64 `json:"difficulty"`
		Value      *uint64 `json:"value"`
		Timestamp  int64   `json:"ts"`
		Expiry     int64   `json:"expiry"`
	}
	if err := c.getJSON(ctx, "/api/network/stats", &report); err != nil {
		return NetworkStats{}, err
	}
	now := time.Now()
	if report.Height == nil || !validHash(report.Hash) || report.Difficulty == nil || *report.Difficulty == 0 || report.Value == nil ||
		report.Timestamp < 1_000_000_000 || report.Timestamp > now.Add(headerFutureLimit).Unix() {
		return NetworkStats{}, errors.New("poolstats: invalid network report")
	}
	if report.Expiry <= now.UnixMilli() || report.Expiry > now.Add(maxResponseAge+maxClockSkew).UnixMilli() {
		return NetworkStats{}, errors.New("poolstats: expired or invalid network report")
	}
	return NetworkStats{
		Height: *report.Height, Hash: strings.ToLower(report.Hash),
		Difficulty: *report.Difficulty, Value: *report.Value,
		Timestamp: time.Unix(report.Timestamp, 0).UTC(),
		ExpiresAt: time.UnixMilli(report.Expiry).UTC(),
	}, nil
}

// Pool history carries quoted decimal fields and a millisecond timestamp.
// Intentionally exclude finder and any future per-miner metadata.
type wireBlock struct {
	Height     *uint64 `json:"height"`
	Hash       string  `json:"hash"`
	Difficulty *uint64 `json:"diff,string"`
	Value      *uint64 `json:"value,string"`
	Timestamp  int64   `json:"ts,string"`
	Shares     *uint64 `json:"shares,string"`
	Mode       string  `json:"pool_type"`
	Valid      *bool   `json:"valid"`
	Unlocked   *bool   `json:"unlocked"`
}

// Bound allocations during decoding. Even a byte-limited response could
// contain hundreds of thousands of small objects or nulls.
type wirePage []wireBlock

func (p *wirePage) UnmarshalJSON(body []byte) error {
	d := json.NewDecoder(bytes.NewReader(body))
	if start, err := d.Token(); err != nil || start != json.Delim('[') {
		return errors.New("poolstats: expected a recent-block array")
	}
	page := make(wirePage, 0, MaxRecentBlocks)
	for d.More() {
		if len(page) >= MaxRecentBlocks {
			return errors.New("poolstats: excessive recent-block count")
		}
		var item wireBlock
		if err := d.Decode(&item); err != nil {
			return err
		}
		page = append(page, item)
	}
	if end, err := d.Token(); err != nil || end != json.Delim(']') {
		return errors.New("poolstats: invalid recent-block array")
	}
	*p = page
	return nil
}

func (c *HTTPClient) GetRecentBlocks(ctx context.Context) ([]PoolBlock, error) {
	var raw wirePage
	if err := c.getJSON(ctx, "/api/pool/blocks", &raw); err != nil {
		return nil, err
	}
	rows := make([]PoolBlock, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	latest := time.Now().Add(maxClockSkew).UnixMilli()
	for i, item := range raw {
		hash := strings.ToLower(item.Hash)
		if item.Height == nil || !validHash(hash) || seen[hash] || item.Difficulty == nil || *item.Difficulty == 0 ||
			item.Value == nil || item.Shares == nil || item.Timestamp < 1_000_000_000_000 || item.Timestamp > latest ||
			item.Valid == nil || item.Unlocked == nil || (item.Mode != "pplns" && item.Mode != "solo") {
			return nil, fmt.Errorf("poolstats: invalid reported block at index %d", i)
		}
		seen[hash] = true
		rows = append(rows, PoolBlock{
			Height: *item.Height, Hash: hash, Difficulty: *item.Difficulty, Value: *item.Value,
			Timestamp: time.UnixMilli(item.Timestamp).UTC(), Shares: *item.Shares, Mode: item.Mode,
			Valid: *item.Valid, Unlocked: *item.Unlocked,
		})
	}
	// Distinct hashes at a common height can reflect alternate branches.
	slices.SortFunc(rows, func(a, b PoolBlock) int {
		return cmp.Or(b.Timestamp.Compare(a.Timestamp), cmp.Compare(b.Height, a.Height), strings.Compare(a.Hash, b.Hash))
	})
	return rows, nil
}
