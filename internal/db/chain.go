package db

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
)

// WorkAnchor identifies the peer head whose cumulative work was accepted.
// Never compare the work of one header with the hash or height of another.
type WorkAnchor struct {
	Height uint64 `json:"height"`
	Hash   string `json:"hash"`
	Work   string `json:"accumulated_work"`
}

// ChainState is the only checkpoint. Height zero is meaningful when Initialized.
// Work describes a verified local tip. During catch-up Pending records the
// selected peer head instead. It protects fork choice but cannot serve traffic
// as a verified tip.
type ChainState struct {
	Initialized bool       `json:"initialized"`
	Start       uint64     `json:"start_height"`
	Height      uint64     `json:"height"`
	Hash        string     `json:"hash"`
	GenesisHash string     `json:"genesis_hash"`
	Work        string     `json:"accumulated_work,omitempty"`
	Pending     WorkAnchor `json:"-"`
	Revision    uint64     `json:"revision"`
	Quarantined bool       `json:"quarantined"`
	Reason      string     `json:"reason,omitempty"`
	VerifiedAt  *time.Time `json:"verified_at,omitempty"`
}

// WorkAnchor returns the last accepted peer observation, including a
// pending head above the published interval. Old partial checkpoints have none.
func (s ChainState) WorkAnchor() WorkAnchor {
	if s.Work != "" {
		return WorkAnchor{Height: s.Height, Hash: s.Hash, Work: s.Work}
	}
	return s.Pending
}

type IndexedBlock struct {
	Block    Block
	Kernels  []Kernel
	Outputs  []Output
	Payments *PaymentIndex
}

var ErrStaleChain = errors.New("db: canonical state changed during fetch")

func (d *DB) ChainState(ctx context.Context) (ChainState, error) {
	return readChain(ctx, d.reader(ctx))
}

func readChain(ctx context.Context, q reader) (ChainState, error) {
	var s ChainState
	err := q.QueryRow(ctx, `SELECT tip_height IS NOT NULL, coalesce(start_height,0),coalesce(tip_height,0),
  tip_hash, genesis_hash, accumulated_work, revision, quarantine_reason, verified_at,
  pending_height, pending_hash, pending_work
  FROM chain_state WHERE singleton`).Scan(&s.Initialized, &s.Start, &s.Height, &s.Hash, &s.GenesisHash, &s.Work, &s.Revision, &s.Reason, &s.VerifiedAt, &s.Pending.Height, &s.Pending.Hash, &s.Pending.Work)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, nil
	}
	if err != nil {
		return ChainState{}, err
	}
	s.Quarantined = s.Reason != ""
	return s, s.validateWork()
}

// Lock even when no checkpoint exists. Never hold a lock while fetching RPC data.
func lockChain(ctx context.Context, tx pgx.Tx, expected ChainState) (ChainState, error) {
	if _, err := tx.Exec(ctx, `LOCK TABLE chain_state IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return ChainState{}, err
	}
	s, err := readChain(ctx, tx)
	if err != nil {
		return s, err
	}
	if !s.SameCheckpoint(expected) {
		return s, ErrStaleChain
	}
	return s, nil
}

func (d *DB) Quarantine(ctx context.Context, expected ChainState, reason string) error {
	if reason == "" {
		return errors.New("db: missing quarantine reason")
	}
	return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		if _, err := lockChain(ctx, tx, expected); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO chain_state (singleton,quarantine_reason,revision) VALUES (true,$1,1)
   ON CONFLICT (singleton) DO UPDATE SET quarantine_reason=$1, revision=chain_state.revision+1`, reason)
		return err
	})
}

// Publish commits a verified local tip. For pages below a peer head use
// PublishPending so the selected head survives interruption and restart.
func (d *DB) Publish(ctx context.Context, expected ChainState, rows []IndexedBlock, truncateFrom *uint64, genesisHash, work string) error {
	if work == "" {
		return errors.New("db: missing tip work")
	}
	return d.publish(ctx, expected, rows, truncateFrom, genesisHash, work, WorkAnchor{})
}

// PublishPending records a connected page below the peer tip. Its work is a
// lower bound for the next peer selection, never a verified_at timestamp.
func (d *DB) PublishPending(ctx context.Context, expected ChainState, rows []IndexedBlock, truncateFrom *uint64, genesisHash string, head WorkAnchor) error {
	if len(rows) == 0 || head.Work == "" || head.Hash == "" || head.Height <= rows[len(rows)-1].Block.Height || head.Height >= math.MaxInt64 {
		return errors.New("db: invalid pending tip")
	}
	return d.publish(ctx, expected, rows, truncateFrom, genesisHash, "", head)
}

// The range, orphan removal and both forms of checkpoint commit together.
func (d *DB) publish(ctx context.Context, expected ChainState, rows []IndexedBlock, truncateFrom *uint64, genesisHash, work string, pending WorkAnchor) error {
	if genesisHash == "" {
		return errors.New("db: empty genesis hash")
	}
	for i, r := range rows {
		b := r.Block
		if b.Height >= math.MaxInt64 || b.Hash == "" || (b.Height == 0 && b.Hash != genesisHash) || len(r.Kernels) != int(b.KernelCount) || len(r.Outputs) != int(b.OutputCount) {
			return fmt.Errorf("db: incomplete or invalid block at %d", b.Height)
		}
		if i > 0 && (rows[i-1].Block.Height+1 != b.Height || rows[i-1].Block.Hash != b.PrevHash) {
			return fmt.Errorf("db: noncontiguous batch at %d", b.Height)
		}
		if err := r.validatePayments(); err != nil {
			return err
		}
		for n, k := range r.Kernels {
			if int(k.Index) != n {
				return fmt.Errorf("db: invalid kernel index at %d", b.Height)
			}
		}
		for n, o := range r.Outputs {
			if int(o.Index) != n {
				return fmt.Errorf("db: invalid output index at %d", b.Height)
			}
		}
	}
	return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		s, err := lockChain(ctx, tx, expected)
		if err != nil {
			return err
		}
		if s.Initialized && s.GenesisHash != genesisHash {
			return errors.New("db: genesis mismatch")
		}
		if !s.Initialized {
			var empty bool
			if err := tx.QueryRow(ctx, emptyHistorySQL).Scan(&empty); err != nil {
				return err
			}
			if !empty {
				return errors.New("db: unverified rows present, use a fresh shadow database")
			}
			if len(rows) == 0 {
				return errors.New("db: empty bootstrap")
			}
		} else {
			var hash string
			if err := tx.QueryRow(ctx, `SELECT hash FROM blocks WHERE height=$1`, s.Height).Scan(&hash); err != nil {
				return err
			}
			if hash != s.Hash {
				return ErrStaleChain
			}
		}
		if truncateFrom != nil {
			from := *truncateFrom
			if !s.Initialized || from <= s.Start || from > s.Height || (len(rows) > 0 && rows[0].Block.Height != from) {
				return errors.New("db: replacement must start immediately above a covered ancestor")
			}
			// Orphan removal depends on the block DELETE cascades. A restore may
			// have changed them since this writer started. Take the lock that
			// DELETE needs before checking, so trigger DDL cannot race the check.
			if _, err := tx.Exec(ctx, `LOCK TABLE blocks IN ROW EXCLUSIVE MODE`); err != nil {
				return fmt.Errorf("db: lock blocks for replacement: %w", err)
			}
			if err := checkSchema(ctx, tx); err != nil {
				return fmt.Errorf("db: unsafe suffix replacement: %w", err)
			}
			// A template at height N is built on N-1, but may already describe a
			// stale observation at N. Collect a fresh observation after replacement.
			for _, q := range []string{`DELETE FROM difficulty_snapshots WHERE height >= $1`, `DELETE FROM template_difficulty_snapshots WHERE height >= $1`, `DELETE FROM blocks WHERE height >= $1`} {
				if _, err := tx.Exec(ctx, q, from); err != nil {
					return fmt.Errorf("db: invalidate suffix: %w", err)
				}
			}
			s.Height = from - 1
			if err := tx.QueryRow(ctx, `SELECT hash FROM blocks WHERE height=$1`, s.Height).Scan(&s.Hash); err != nil {
				return err
			}
		}
		if len(rows) > 0 {
			first, last := rows[0].Block, rows[len(rows)-1].Block
			if s.Initialized {
				if first.Height > s.Height+1 || last.Height+1 < s.Start {
					return errors.New("db: range would introduce a gap")
				}
				if first.Height > s.Start {
					var prev string
					if err := tx.QueryRow(ctx, `SELECT hash FROM blocks WHERE height=$1`, first.Height-1).Scan(&prev); err != nil {
						return err
					}
					if prev != first.PrevHash {
						return fmt.Errorf("db: parent mismatch at %d", first.Height)
					}
				}
				if last.Height < s.Height {
					var next string
					if err := tx.QueryRow(ctx, `SELECT prev_hash FROM blocks WHERE height=$1`, last.Height+1).Scan(&next); err != nil {
						return err
					}
					if next != last.Hash {
						return fmt.Errorf("db: successor mismatch at %d", last.Height)
					}
				}
				// Backfills may repair child rows and measurements, never switch
				// branches in the middle of existing coverage.
				for _, r := range rows {
					b := r.Block
					if b.Height >= s.Start && b.Height <= s.Height {
						var hash string
						if err := tx.QueryRow(ctx, `SELECT hash FROM blocks WHERE height=$1`, b.Height).Scan(&hash); err != nil {
							return err
						}
						if hash != b.Hash {
							return fmt.Errorf("db: conflicting replay at %d", b.Height)
						}
					}
				}
			}
			if err := storeRange(ctx, tx, rows); err != nil {
				return err
			}
			if !s.Initialized || first.Height < s.Start {
				s.Start = first.Height
			}
			if !s.Initialized || last.Height >= s.Height {
				s.Height, s.Hash = last.Height, last.Hash
			}
		}
		next := ChainState{Initialized: true, Height: s.Height, Hash: s.Hash, Work: work, Pending: pending}
		if err := next.checkPublication(expected, truncateFrom != nil); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO chain_state AS c
   (singleton,start_height,tip_height,tip_hash,genesis_hash,accumulated_work,revision,verified_at,pending_height,pending_hash,pending_work)
   VALUES (true,$1,$2,$3,$4,$5,1,CASE WHEN $5<>'' THEN clock_timestamp() END,$6,$7,$8)
   ON CONFLICT (singleton) DO UPDATE SET start_height=$1,tip_height=$2,tip_hash=$3,genesis_hash=$4,
    accumulated_work=$5, revision=c.revision+1, quarantine_reason='', verified_at=excluded.verified_at,
    pending_height=$6, pending_hash=$7, pending_work=$8`, s.Start, s.Height, s.Hash, genesisHash, work, pending.Height, pending.Hash, pending.Work)
		return err
	})
}

func storeRange(ctx context.Context, tx pgx.Tx, rows []IndexedBlock) error {
	from, to := rows[0].Block.Height, rows[len(rows)-1].Block.Height
	for _, q := range []string{`DELETE FROM kernels WHERE block_height BETWEEN $1 AND $2`, `DELETE FROM outputs WHERE block_height BETWEEN $1 AND $2`, `DELETE FROM output_spends WHERE block_height BETWEEN $1 AND $2`, `DELETE FROM block_kernels WHERE block_height BETWEEN $1 AND $2`} {
		if _, err := tx.Exec(ctx, q, from, to); err != nil {
			return err
		}
	}
	var kernels, outputs, spends [][]any
	for _, r := range rows {
		r.Block.paymentInputs = nil
		if p := r.Payments; p != nil {
			n := int32(len(p.Spent))
			r.Block.paymentInputs = &n
			for i, hash := range p.Spent {
				spends = append(spends, []any{r.Block.Height, i, hash})
			}
		}
		if err := upsertBlock(ctx, tx, r.Block); err != nil {
			return err
		}
		for _, k := range r.Kernels {
			kernels = append(kernels, []any{r.Block.Height, k.Index, k.Features, k.Fee, k.LockHeight, nonNilBytes(k.Excess), nonNilBytes(k.ExcessSigNonce), nonNilBytes(k.ExcessSigSignature), nonNilBytes(k.Hash)})
		}
		for i, o := range r.Outputs {
			var hash, ref []byte
			var minimum *uint64
			if p := r.Payments; p != nil {
				receipt := &p.Created[i]
				hash, ref, minimum = receipt.OutputHash, receipt.Reference, &receipt.Minimum
			}
			outputs = append(outputs, []any{r.Block.Height, o.Index, o.FeaturesVersion, o.OutputType, o.Maturity, nonNilBytes(o.CoinbaseExtra), nonNilBytes(o.Commitment), hash, ref, minimum})
		}
	}
	if len(kernels) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"kernels"}, []string{"block_height", "kernel_index", "features", "fee", "lock_height", "excess", "excess_sig_nonce", "excess_sig_signature", "hash"}, pgx.CopyFromRows(kernels)); err != nil {
			return fmt.Errorf("db: publish kernels: %w", err)
		}
	}
	if len(outputs) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"outputs"}, []string{"block_height", "output_index", "features_version", "output_type", "maturity", "coinbase_extra", "commitment", "output_hash", "payment_reference", "minimum_value_promise"}, pgx.CopyFromRows(outputs)); err != nil {
			return fmt.Errorf("db: publish outputs: %w", err)
		}
	}
	if len(spends) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"output_spends"}, []string{"block_height", "input_index", "output_hash"}, pgx.CopyFromRows(spends)); err != nil {
			return fmt.Errorf("db: publish spends: %w", err)
		}
	}
	return nil
}

// ReadSnapshot shares a single read-only transaction across the database
// lookups for a response, including the coverage headers and child collections.
type snapshotKey struct{ db *DB }

func (d *DB) reader(ctx context.Context) reader {
	if tx, ok := ctx.Value(snapshotKey{d}).(pgx.Tx); ok {
		return tx
	}
	return d.Pool
}
func (d *DB) ReadSnapshot(ctx context.Context, f func(context.Context) error) error {
	if _, ok := ctx.Value(snapshotKey{d}).(pgx.Tx); ok {
		return f(ctx)
	}
	return pgx.BeginTxFunc(ctx, d.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		return f(context.WithValue(ctx, snapshotKey{d}, tx))
	})
}

// BlockDetail reads a single MVCC snapshot, including both child collections.
func (d *DB) BlockDetail(ctx context.Context, height uint64) (IndexedBlock, error) {
	var out IndexedBlock
	err := d.ReadSnapshot(ctx, func(ctx context.Context) error {
		tx := d.reader(ctx)
		var err error
		if out.Block, err = readBlock(ctx, tx, height); err != nil {
			return err
		}
		if out.Kernels, err = readKernels(ctx, tx, height); err != nil {
			return err
		}
		out.Outputs, err = readOutputs(ctx, tx, height)
		return err
	})
	return out, err
}

// A poll may have started just before a reorg. Serialize its short write
// against publication, then compare the observation to the current branch.
func snapshotCheckpoint(ctx context.Context, tx pgx.Tx) (ChainState, error) {
	if _, err := tx.Exec(ctx, "LOCK TABLE chain_state IN SHARE MODE"); err != nil {
		return ChainState{}, err
	}
	st, err := readChain(ctx, tx)
	if err == nil && st.Quarantined {
		return st, ErrStaleChain
	}
	return st, err
}

// IndexGenesis supplies the network identity to optional live gRPC clients.
func (d *DB) IndexGenesis(ctx context.Context) (string, error) {
	s, err := d.ChainState(ctx)
	if err != nil {
		return "", err
	}
	if s.Quarantined {
		return "", ErrStaleChain
	}
	return s.GenesisHash, nil
}
