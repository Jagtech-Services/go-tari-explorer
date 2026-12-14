package db

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
)

// A successful read with no sample returns (nil, nil). A zero transaction
// count is still a real sample. Poll order need not match insertion order.
const mempoolObservationSQL = `
 SELECT id,snapshot_time,unconfirmed_txs,reorg_txs,unconfirmed_weight
 FROM mempool_snapshots ORDER BY snapshot_time DESC,id DESC LIMIT 1`

// LatestMempoolSnapshot returns the newest validated aggregate or nil for
// an empty history. A failed validation must not silently select an older row.
func (d *DB) LatestMempoolSnapshot(ctx context.Context) (*MempoolSnapshot, error) {
	var s MempoolSnapshot
	err := d.reader(ctx).QueryRow(ctx, mempoolObservationSQL).Scan(&s.ID, &s.SnapshotTime, &s.UnconfirmedTxs, &s.ReorgTxs, &s.UnconfirmedWeight)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

func (d *DB) MempoolObservation(ctx context.Context) (*time.Time, error) {
	s, err := d.LatestMempoolSnapshot(ctx)
	if err != nil || s == nil {
		return nil, err
	}
	return &s.SnapshotTime, nil
}

// TemplateObservation tracks the last refresh for the current parent.
// A missing algorithm stays visible even if the other three are fresh.
type TemplateObservation struct {
	Algo       string
	RecordedAt *time.Time
}

// Each subquery can seek one (algo,height) key. The current parent and its
// samples come from one statement snapshot. Never sweep historical templates.
const templateObservationSQL = `
 SELECT a.algo,
   (SELECT t.recorded_at FROM template_difficulty_snapshots t
    WHERE t.algo=a.algo AND t.height=c.tip_height+1 AND t.parent_hash=c.tip_hash
    LIMIT 1)
 FROM unnest($1::text[]) a(algo) LEFT JOIN chain_state c ON c.singleton`

func (d *DB) TemplateObservations(ctx context.Context) ([]TemplateObservation, error) {
	// Use the protocol allowlist for metric labels, never arbitrary table data.
	algos := []string{string(poolattr.PowAlgoRXM), string(poolattr.PowAlgoSHA3X), string(poolattr.PowAlgoRXT), string(poolattr.PowAlgoC29)}
	rows, err := d.reader(ctx).Query(ctx, templateObservationSQL, algos)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]TemplateObservation, 0, len(algos))
	for rows.Next() {
		var item TemplateObservation
		if err := rows.Scan(&item.Algo, &item.RecordedAt); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
