// Package db owns the PostgreSQL schema and the explorer’s canonical index.
package db

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.up.sql
var migrationFS embed.FS

// DB wraps a pgx connection pool with the query methods this repo needs.
type DB struct {
	Pool *pgxpool.Pool
}

// Connect opens a pgx pool against dsn and returns a ready-to-use DB. Callers are
// responsible for calling Close when done. dsn is a standard Postgres connection string,
// e.g. "postgres://user:pass@localhost:5432/tari_explorer?sslmode=disable".
func Connect(ctx context.Context, dsn string) (*DB, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("db: invalid connection settings")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("db: PostgreSQL connection unavailable")
	}
	return &DB{Pool: pool}, nil
}

func (d *DB) Close() {
	d.Pool.Close()
}

// Migrate serializes the ledger check and each transactional migration across
// processes. Never return a session holding the lock to the pool.
func (d *DB) Migrate(ctx context.Context) error {
	conn, err := d.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("db: acquire migration connection: %w", err)
	}
	defer conn.Release()
	const migrationLock int64 = 0x544152494d494752
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLock); err != nil {
		_ = conn.Conn().Close(context.Background())
		return fmt.Errorf("db: lock migrations: %w", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(cleanup, `SELECT pg_advisory_unlock($1)`, migrationLock).Scan(&unlocked); err != nil || !unlocked {
			_ = conn.Conn().Close(cleanup)
		}
	}()
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return fmt.Errorf("db: migrate: create schema_migrations: %w", err)
	}

	entries, err := fs.Glob(migrationFS, "migrations/*.up.sql")
	if err != nil {
		return fmt.Errorf("db: migrate: glob: %w", err)
	}
	sort.Strings(entries)

	for _, entry := range entries {
		version := strings.TrimSuffix(strings.TrimPrefix(entry, "migrations/"), ".up.sql")

		var alreadyApplied bool
		err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&alreadyApplied)
		if err != nil {
			return fmt.Errorf("db: migrate: check %s: %w", version, err)
		}
		if alreadyApplied {
			continue
		}

		sqlBytes, err := migrationFS.ReadFile(entry)
		if err != nil {
			return fmt.Errorf("db: migrate: read %s: %w", entry, err)
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("db: migrate: begin %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("db: migrate: apply %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("db: migrate: record %s: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("db: migrate: commit %s: %w", version, err)
		}
	}
	return checkSchema(ctx, conn)
}

// Block is the row shape for the `blocks` table: a full decomposition of the real Tari
// protobuf BlockHeader message (github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated,
// block.proto) plus its nested ProofOfWork message (1:1 per block, so flattened into
// this same row rather than a separate table, with a pow_ prefix on its two fields),
// plus the pre-existing block-level summary fields (string PowAlgo classification,
// PoolTag, KernelCount/OutputCount) that are derived from the block body rather than
// the header itself.
//
// Hash/PrevHash stay hex-encoded strings (as originally stored, and as rendered
// verbatim by internal/server's templates) rather than the proto's raw []byte, to avoid
// a breaking change to the UI layer. Every other BlockHeader/ProofOfWork field is carried
// as its real wire type: []byte for proto `bytes` fields, uint64/uint32 for proto
// integer fields.
//
// JSON tags below are consumed by internal/server/api.go's GET /api/blocks and
// GET /api/blocks/{height} routes, which marshal this struct directly rather than
// going through the HTML-only blockView adapter (blockView's TimeString()/
// PoolDisplay()/etc. methods exist purely for template display and have no bearing on
// the JSON API). The []byte fields (everything except Hash/PrevHash, which are already
// hex strings) marshal via encoding/json's default []byte behavior (a base64 string) -
// a deliberate scope decision, not an oversight: these are secondary merkle-root/offset
// fields, not the primary searchable identifiers (unlike Kernel.ExcessSig*/
// Output.Commitment, still base64 here too for the same "raw struct, no bespoke
// per-field hex encoding" consistency - see the dispatch brief's PR description note).
type Block struct {
	// BlockHeader fields (github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated.BlockHeader).
	Height            uint64 `json:"height"`
	Hash              string `json:"hash"` // hex-encoded BlockHeader.Hash
	Version           uint32 `json:"version"`
	PrevHash          string `json:"prev_hash"` // hex-encoded BlockHeader.PrevHash
	Timestamp         int64  `json:"timestamp"`
	OutputMr          []byte `json:"output_mr"`
	BlockOutputMr     []byte `json:"block_output_mr"`
	KernelMr          []byte `json:"kernel_mr"`
	InputMr           []byte `json:"input_mr"`
	TotalKernelOffset []byte `json:"total_kernel_offset"`
	Nonce             uint64 `json:"nonce"`
	KernelMmrSize     uint64 `json:"kernel_mmr_size"`
	OutputMmrSize     uint64 `json:"output_mmr_size"`
	TotalScriptOffset []byte `json:"total_script_offset"`
	ValidatorNodeMr   []byte `json:"validator_node_mr"`
	ValidatorNodeSize uint64 `json:"validator_node_size"`

	// ProofOfWork fields (BlockHeader.Pow), flattened with a pow_ prefix. PowAlgoRaw is
	// the raw wire id (0=RXM, 1=SHA3X, 2=RXT, 3=C29); PowAlgo below is the classified
	// string built from it via internal/poolattr.AlgoFromRaw - both are kept, see
	// migrations/0002_block_header_decomposition.up.sql.
	PowAlgoRaw uint64 `json:"pow_algo_raw"`
	PowData    []byte `json:"pow_data"`

	// Block-level summary fields, derived from the block body (AggregateBody), not the
	// header - pre-existing from 0001_init, unchanged by this decomposition.
	PowAlgo     string  `json:"pow_algo"` // "RXM" | "RXT" | "C29" | "SHA3X" (see internal/poolattr)
	Difficulty  uint64  `json:"difficulty"`
	KernelCount int32   `json:"kernel_count"`
	OutputCount int32   `json:"output_count"`
	PoolTag     *string `json:"pool_tag"` // nil == unattributed
	// Filled atomically from IndexedBlock.Payments. NULL marks legacy history.
	paymentInputs *int32

	// RewardMicroMinotari is the verified header subsidy plus fees. Legacy
	// unknown values remain zero and are counted separately in aggregations.
	RewardMicroMinotari uint64 `json:"reward_micro_minotari"`
	// AdjustedDifficulty is the target after consensus backoff. AchievedDifficulty
	// is the proof score, not a hash rate. Missing observations stay nil.
	AdjustedDifficulty *uint64 `json:"adjusted_difficulty"`
	AchievedDifficulty *uint64 `json:"achieved_difficulty"`
}

type executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}
type reader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// UpsertBlock is for isolated fixtures. Indexers must call Publish.
func (d *DB) UpsertBlock(ctx context.Context, b Block) error {
	return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		if _, err := lockChain(ctx, tx, ChainState{}); err != nil {
			return err
		}
		return upsertBlock(ctx, tx, b)
	})
}
func upsertBlock(ctx context.Context, q executor, b Block) error {
	_, err := q.Exec(ctx, `
		INSERT INTO blocks (
			height, hash, version, prev_hash, "timestamp",
			output_mr, block_output_mr, kernel_mr, input_mr, total_kernel_offset, nonce,
			pow_algo_raw, pow_data,
			kernel_mmr_size, output_mmr_size, total_script_offset, validator_node_mr, validator_node_size,
			pow_algo, difficulty, kernel_count, output_count, pool_tag, reward_micro_minotari,
			adjusted_difficulty, achieved_difficulty, payment_input_count
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27)
		ON CONFLICT (height) DO UPDATE SET
			hash = EXCLUDED.hash,
			version = EXCLUDED.version,
			prev_hash = EXCLUDED.prev_hash,
			"timestamp" = EXCLUDED."timestamp",
			output_mr = EXCLUDED.output_mr,
			block_output_mr = EXCLUDED.block_output_mr,
			kernel_mr = EXCLUDED.kernel_mr,
			input_mr = EXCLUDED.input_mr,
			total_kernel_offset = EXCLUDED.total_kernel_offset,
			nonce = EXCLUDED.nonce,
			pow_algo_raw = EXCLUDED.pow_algo_raw,
			pow_data = EXCLUDED.pow_data,
			kernel_mmr_size = EXCLUDED.kernel_mmr_size,
			output_mmr_size = EXCLUDED.output_mmr_size,
			total_script_offset = EXCLUDED.total_script_offset,
			validator_node_mr = EXCLUDED.validator_node_mr,
			validator_node_size = EXCLUDED.validator_node_size,
			pow_algo = EXCLUDED.pow_algo,
			difficulty = CASE WHEN blocks.hash = EXCLUDED.hash THEN COALESCE(NULLIF(EXCLUDED.difficulty,0),blocks.difficulty) ELSE EXCLUDED.difficulty END,
			kernel_count = EXCLUDED.kernel_count,
			output_count = EXCLUDED.output_count,
			payment_input_count = EXCLUDED.payment_input_count,
			pool_tag = EXCLUDED.pool_tag,
			reward_micro_minotari = CASE WHEN blocks.hash = EXCLUDED.hash THEN COALESCE(NULLIF(EXCLUDED.reward_micro_minotari,0),blocks.reward_micro_minotari) ELSE EXCLUDED.reward_micro_minotari END,
			adjusted_difficulty = CASE WHEN blocks.hash = EXCLUDED.hash THEN COALESCE(EXCLUDED.adjusted_difficulty,blocks.adjusted_difficulty) ELSE EXCLUDED.adjusted_difficulty END,
			achieved_difficulty = CASE WHEN blocks.hash = EXCLUDED.hash THEN COALESCE(EXCLUDED.achieved_difficulty,blocks.achieved_difficulty) ELSE EXCLUDED.achieved_difficulty END
	`,
		b.Height, b.Hash, b.Version, b.PrevHash, b.Timestamp,
		nonNilBytes(b.OutputMr), nonNilBytes(b.BlockOutputMr), nonNilBytes(b.KernelMr), nonNilBytes(b.InputMr), nonNilBytes(b.TotalKernelOffset), b.Nonce,
		b.PowAlgoRaw, nonNilBytes(b.PowData),
		b.KernelMmrSize, b.OutputMmrSize, nonNilBytes(b.TotalScriptOffset), nonNilBytes(b.ValidatorNodeMr), b.ValidatorNodeSize,
		b.PowAlgo, b.Difficulty, b.KernelCount, b.OutputCount, b.PoolTag, b.RewardMicroMinotari,
		b.AdjustedDifficulty, b.AchievedDifficulty, b.paymentInputs,
	)
	if err != nil {
		return fmt.Errorf("db: upsert block %d: %w", b.Height, err)
	}
	return nil
}

// blockColumns is the shared column list (and scan order) used by ListBlocks and
// GetBlock, so the two queries can't silently drift out of sync with each other or
// with scanBlockRow below.
const blockColumns = `
	height, hash, version, prev_hash, "timestamp",
	output_mr, block_output_mr, kernel_mr, input_mr, total_kernel_offset, nonce,
	pow_algo_raw, pow_data,
	kernel_mmr_size, output_mmr_size, total_script_offset, validator_node_mr, validator_node_size,
	pow_algo, difficulty, kernel_count, output_count, pool_tag, reward_micro_minotari,
	adjusted_difficulty, achieved_difficulty, payment_input_count
`

// scanBlockRow scans a row shaped like blockColumns into a Block.
func scanBlockRow(row pgx.Row, b *Block) error {
	return row.Scan(
		&b.Height, &b.Hash, &b.Version, &b.PrevHash, &b.Timestamp,
		&b.OutputMr, &b.BlockOutputMr, &b.KernelMr, &b.InputMr, &b.TotalKernelOffset, &b.Nonce,
		&b.PowAlgoRaw, &b.PowData,
		&b.KernelMmrSize, &b.OutputMmrSize, &b.TotalScriptOffset, &b.ValidatorNodeMr, &b.ValidatorNodeSize,
		&b.PowAlgo, &b.Difficulty, &b.KernelCount, &b.OutputCount, &b.PoolTag, &b.RewardMicroMinotari,
		&b.AdjustedDifficulty, &b.AchievedDifficulty, &b.paymentInputs,
	)
}

// ListBlocks returns up to limit blocks ordered by height descending, starting strictly
// below beforeHeight (pass a very large value, e.g. math.MaxInt64, for the first page).
// Used to drive the paginated blocks list.
func (d *DB) ListBlocks(ctx context.Context, beforeHeight int64, limit int) ([]Block, error) {
	rows, err := d.reader(ctx).Query(ctx, `
		SELECT `+blockColumns+`
		FROM blocks
		WHERE height < $1
		ORDER BY height DESC
		LIMIT $2
	`, beforeHeight, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list blocks: %w", err)
	}
	defer rows.Close()

	var out []Block
	for rows.Next() {
		var b Block
		if err := scanBlockRow(rows, &b); err != nil {
			return nil, fmt.Errorf("db: list blocks: scan: %w", err)
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// GetBlock returns a single block by height, or pgx.ErrNoRows if it doesn't exist.
func (d *DB) GetBlock(ctx context.Context, height uint64) (Block, error) {
	return readBlock(ctx, d.reader(ctx), height)
}
func readBlock(ctx context.Context, q reader, height uint64) (Block, error) {
	var b Block
	err := scanBlockRow(q.QueryRow(ctx, `
		SELECT `+blockColumns+`
		FROM blocks
		WHERE height = $1
	`, height), &b)
	if err != nil {
		if err == pgx.ErrNoRows {
			return Block{}, pgx.ErrNoRows
		}
		return Block{}, fmt.Errorf("db: get block %d: %w", height, err)
	}
	return b, nil
}

// MaxIndexedHeight returns the highest height currently stored, or 0 if the table is
// empty. Used by the indexer to know where backfill should resume.
func (d *DB) MaxIndexedHeight(ctx context.Context) (uint64, error) {
	var max *uint64
	err := d.reader(ctx).QueryRow(ctx, `SELECT MAX(height) FROM blocks`).Scan(&max)
	if err != nil {
		return 0, fmt.Errorf("db: max indexed height: %w", err)
	}
	if max == nil {
		return 0, nil
	}
	return *max, nil
}

// Kernel is the row shape for the `kernels` table: one row per
// github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated.TransactionKernel found in a
// block's body, keyed on (BlockHeight, Index). ExcessSigSignature is the canonical
// per-transaction identifier used by internal/txsearch and the live TransactionState
// RPC; ExcessSigNonce is carried alongside it because the two together make up the
// real wire Signature message (public_nonce + signature), not because the nonce alone
// is useful for lookups.
// JSON tags mirror db.Block's own convention (see that type's doc comment) - []byte
// fields marshal as base64 strings via encoding/json's default behavior, a raw-struct
// choice consistent with every other JSON-tagged type in this package, not a per-field
// hex-encoding pass. Consumed by internal/server/api.go's GET /api/blocks/{height}.
type Kernel struct {
	BlockHeight        uint64 `json:"block_height"`
	Index              int32  `json:"index"`
	Features           uint64 `json:"features"`
	Fee                uint64 `json:"fee"`
	LockHeight         uint64 `json:"lock_height"`
	Excess             []byte `json:"excess"`
	ExcessSigNonce     []byte `json:"excess_sig_nonce"`
	ExcessSigSignature []byte `json:"excess_sig_signature"`
	Hash               []byte `json:"hash"`
}

// Output is the row shape for the `outputs` table: one row per
// tari_generated.TransactionOutput found in a block's body, keyed on
// (BlockHeight, Index). FeaturesVersion/OutputType/Maturity/CoinbaseExtra come from
// the output's nested OutputFeatures message; Commitment is the output's own
// homomorphic commitment, searchable via SearchUtxos.
//
// JSON tags mirror Kernel's own convention above (raw struct, default base64 []byte
// encoding). Consumed by internal/server/api.go's GET /api/blocks/{height}.
type Output struct {
	BlockHeight     uint64 `json:"block_height"`
	Index           int32  `json:"index"`
	FeaturesVersion uint32 `json:"features_version"`
	OutputType      uint32 `json:"output_type"`
	Maturity        uint64 `json:"maturity"`
	CoinbaseExtra   []byte `json:"coinbase_extra"`
	Commitment      []byte `json:"commitment"`
}

// nonNilBytes coalesces a nil []byte to an empty (non-nil) one. Needed because
// tari_generated's proto3 getters (e.g. TransactionKernel.GetExcess,
// OutputFeatures.GetCoinbaseExtra) return a nil slice for an unset/empty bytes field -
// completely normal for, say, a non-coinbase output's CoinbaseExtra - but pgx sends a
// nil []byte as SQL NULL, which the kernels/outputs columns below reject (NOT NULL,
// per migrations/0003_kernels_outputs.up.sql). Without this, indexing any block
// containing a standard (non-coinbase) output would fail outright.
func nonNilBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// ReplaceKernelsForBlock atomically replaces every kernel row for blockHeight with
// kernels, inside a single transaction. DELETE-then-INSERT (rather than a diffing
// update) is the simplest correct approach here: kernels have no natural per-row
// update-key within a block re-index (there's nothing to ON CONFLICT against short of
// the same (block_height, kernel_index) pair this already keys on), and block bodies
// are small enough - typically tens of kernels/outputs, not thousands - that a full
// delete+reinsert per re-indexed block is not a meaningful perf concern. Safe to call
// with an empty kernels slice (e.g. a block with no kernels), which simply clears any
// previously stored rows for that height.
func (d *DB) ReplaceKernelsForBlock(ctx context.Context, blockHeight uint64, kernels []Kernel) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: replace kernels for block %d: begin: %w", blockHeight, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := lockChain(ctx, tx, ChainState{}); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `DELETE FROM kernels WHERE block_height = $1`, blockHeight); err != nil {
		return fmt.Errorf("db: replace kernels for block %d: delete: %w", blockHeight, err)
	}
	for _, k := range kernels {
		if _, err := tx.Exec(ctx, `
			INSERT INTO kernels (
				block_height, kernel_index, features, fee, lock_height,
				excess, excess_sig_nonce, excess_sig_signature, hash
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, blockHeight, k.Index, k.Features, k.Fee, k.LockHeight,
			nonNilBytes(k.Excess), nonNilBytes(k.ExcessSigNonce), nonNilBytes(k.ExcessSigSignature), nonNilBytes(k.Hash)); err != nil {
			return fmt.Errorf("db: replace kernels for block %d: insert index %d: %w", blockHeight, k.Index, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: replace kernels for block %d: commit: %w", blockHeight, err)
	}
	return nil
}

// ReplaceOutputsForBlock atomically replaces every output row for blockHeight with
// outputs, inside a single transaction. Same DELETE-then-INSERT rationale as
// ReplaceKernelsForBlock above.
func (d *DB) ReplaceOutputsForBlock(ctx context.Context, blockHeight uint64, outputs []Output) error {
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: replace outputs for block %d: begin: %w", blockHeight, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := lockChain(ctx, tx, ChainState{}); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `DELETE FROM outputs WHERE block_height = $1`, blockHeight); err != nil {
		return fmt.Errorf("db: replace outputs for block %d: delete: %w", blockHeight, err)
	}
	for _, o := range outputs {
		if _, err := tx.Exec(ctx, `
			INSERT INTO outputs (
				block_height, output_index, features_version, output_type, maturity,
				coinbase_extra, commitment
			) VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, blockHeight, o.Index, o.FeaturesVersion, o.OutputType, o.Maturity,
			nonNilBytes(o.CoinbaseExtra), nonNilBytes(o.Commitment)); err != nil {
			return fmt.Errorf("db: replace outputs for block %d: insert index %d: %w", blockHeight, o.Index, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: replace outputs for block %d: commit: %w", blockHeight, err)
	}
	return nil
}

// kernelColumns/scanKernelRow mirror blockColumns/scanBlockRow's pattern above, keeping
// the column list and scan order for `kernels` in one place.
const kernelColumns = `
	block_height, kernel_index, features, fee, lock_height,
	excess, excess_sig_nonce, excess_sig_signature, hash
`

func scanKernelRow(row pgx.Row, k *Kernel) error {
	return row.Scan(
		&k.BlockHeight, &k.Index, &k.Features, &k.Fee, &k.LockHeight,
		&k.Excess, &k.ExcessSigNonce, &k.ExcessSigSignature, &k.Hash,
	)
}

// GetKernelsForBlock returns every kernel row for blockHeight, ordered by kernel_index
// ascending (the order they appeared in the block's body).
func (d *DB) GetKernelsForBlock(ctx context.Context, blockHeight uint64) ([]Kernel, error) {
	return readKernels(ctx, d.reader(ctx), blockHeight)
}
func readKernels(ctx context.Context, q reader, blockHeight uint64) ([]Kernel, error) {
	rows, err := q.Query(ctx, `
		SELECT `+kernelColumns+`
		FROM kernels
		WHERE block_height = $1
		ORDER BY kernel_index ASC
	`, blockHeight)
	if err != nil {
		return nil, fmt.Errorf("db: get kernels for block %d: %w", blockHeight, err)
	}
	defer rows.Close()

	var out []Kernel
	for rows.Next() {
		var k Kernel
		if err := scanKernelRow(rows, &k); err != nil {
			return nil, fmt.Errorf("db: get kernels for block %d: scan: %w", blockHeight, err)
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// outputColumns/scanOutputRow mirror kernelColumns/scanKernelRow above for `outputs`.
const outputColumns = `
	block_height, output_index, features_version, output_type, maturity,
	coinbase_extra, commitment
`

func scanOutputRow(row pgx.Row, o *Output, extra ...any) error {
	fields := []any{&o.BlockHeight, &o.Index, &o.FeaturesVersion, &o.OutputType, &o.Maturity,
		&o.CoinbaseExtra, &o.Commitment}
	return row.Scan(append(fields, extra...)...)
}

// GetOutputsForBlock returns every output row for blockHeight, ordered by output_index
// ascending (the order they appeared in the block's body).
func (d *DB) GetOutputsForBlock(ctx context.Context, blockHeight uint64) ([]Output, error) {
	return readOutputs(ctx, d.reader(ctx), blockHeight)
}
func readOutputs(ctx context.Context, q reader, blockHeight uint64) ([]Output, error) {
	rows, err := q.Query(ctx, `
		SELECT `+outputColumns+`
		FROM outputs
		WHERE block_height = $1
		ORDER BY output_index ASC
	`, blockHeight)
	if err != nil {
		return nil, fmt.Errorf("db: get outputs for block %d: %w", blockHeight, err)
	}
	defer rows.Close()

	var out []Output
	for rows.Next() {
		var o Output
		if err := scanOutputRow(rows, &o); err != nil {
			return nil, fmt.Errorf("db: get outputs for block %d: scan: %w", blockHeight, err)
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// Resolve at most two rows so duplicate identifiers are reported as
// pgx.ErrTooManyRows. Missing results use pgx.ErrNoRows.
func (d *DB) FindKernelByExcessSigSignature(ctx context.Context, sig []byte) (Kernel, error) {
	return d.findKernel(ctx, "excess_sig_signature = $1", sig)
}
func (d *DB) FindKernelByExcessSig(ctx context.Context, nonce, sig []byte) (Kernel, error) {
	return d.findKernel(ctx, "excess_sig_nonce = $1 AND excess_sig_signature = $2", nonce, sig)
}
func (d *DB) findKernel(ctx context.Context, predicate string, args ...any) (Kernel, error) {
	rows, err := d.reader(ctx).Query(ctx, "SELECT "+kernelColumns+" FROM kernels WHERE "+predicate+" LIMIT 2", args...)
	if err != nil {
		return Kernel{}, err
	}
	return pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (Kernel, error) {
		var k Kernel
		err := scanKernelRow(row, &k)
		return k, err
	})
}
func (d *DB) FindOutputByCommitment(ctx context.Context, commitment []byte) (Output, error) {
	rows, err := d.reader(ctx).Query(ctx, "SELECT "+outputColumns+" FROM outputs WHERE commitment=$1 LIMIT 2", commitment)
	if err != nil {
		return Output{}, err
	}
	return pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (Output, error) {
		var o Output
		err := scanOutputRow(row, &o)
		return o, err
	})
}

// AlgoBucketRow is one row of the height-bucketed pow-algo aggregation report: a
// [BucketStart, BucketEnd] inclusive height range, plus the count of blocks in that
// range attributed to each of the four known internal/poolattr.PowAlgo values.
type AlgoBucketRow struct {
	BucketStart uint64 `json:"bucket_start"`
	BucketEnd   uint64 `json:"bucket_end"`
	RXM         int64  `json:"rxm"`
	RXT         int64  `json:"rxt"`
	C29         int64  `json:"c29"`
	SHA3X       int64  `json:"sha3x"`
}

// AlgoBucketCounts groups blocks in [fromHeight, toHeight] (inclusive) into consecutive
// buckets of bucketSize heights (bucket boundaries aligned to multiples of bucketSize,
// e.g. bucket-size 1000 gives buckets [0,999], [1000,1999], ...) and counts, per bucket,
// how many blocks were mined on each pow_algo. The aggregation is done entirely in
// Postgres via integer bucketing + FILTER-clause conditional counts - this table can
// have tens of thousands of rows, so we never pull raw rows into Go to aggregate here.
// Results are ordered by bucket_start ascending. bucketSize must be > 0.
func (d *DB) AlgoBucketCounts(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64) ([]AlgoBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: algo bucket counts: bucket size must be > 0")
	}

	rows, err := d.reader(ctx).Query(ctx, `
		SELECT
			(height / $1) * $1 AS bucket_start,
			COUNT(*) FILTER (WHERE pow_algo = 'RXM')   AS rxm,
			COUNT(*) FILTER (WHERE pow_algo = 'RXT')   AS rxt,
			COUNT(*) FILTER (WHERE pow_algo = 'C29')   AS c29,
			COUNT(*) FILTER (WHERE pow_algo = 'SHA3X') AS sha3x
		FROM blocks
		WHERE height BETWEEN $2 AND $3
		GROUP BY bucket_start
		ORDER BY bucket_start ASC
	`, bucketSize, fromHeight, toHeight)
	if err != nil {
		return nil, fmt.Errorf("db: algo bucket counts: %w", err)
	}
	defer rows.Close()

	var out []AlgoBucketRow
	for rows.Next() {
		var r AlgoBucketRow
		if err := rows.Scan(&r.BucketStart, &r.RXM, &r.RXT, &r.C29, &r.SHA3X); err != nil {
			return nil, fmt.Errorf("db: algo bucket counts: scan: %w", err)
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// PoolTagMapping is one entry in an ordered "known tag-family -> canonical display
// name" mapping, used to fold a single pool operator's multiple per-node/per-worker
// pool_tag values (e.g. WUFJagtechE0, WUFJagtechS1, WUF  Ahri   , ...) into one display
// series for the pool-share chart, and to select that same family for the per-pool
// algo-breakdown view. This is a display/query-layer concept only: it is evaluated
// entirely inside PoolShareBucketCounts/AlgoBucketCountsForPool's SQL and never writes
// back to (or reads a decision from) the stored pool_tag column - internal/poolattr's
// attribution logic is unaffected by this mapping.
//
// MatchPrefix is checked via `pool_tag LIKE MatchPrefix || '%'`. Callers pass an
// ordered []PoolTagMapping; entries are tried in order and the first match wins, so
// list more specific prefixes before more general ones if that ever matters. A
// pool_tag that matches no entry falls back to being its own series, unchanged from
// this mechanism not existing at all - so adding no entries (nil/empty slice)
// reproduces the pre-mapping behavior exactly, and adding a second pool operator's
// per-node family later is just appending one more {MatchPrefix, CanonicalName} entry,
// not a new code path. See internal/analysis.DefaultPoolTagMappings for the current
// production entry (WUF -> Jagtech) and how it was derived from live data.
type PoolTagMapping struct {
	MatchPrefix   string
	CanonicalName string
}

// PoolShareBucketRow is one (bucket, pool) row of the height-bucketed pool market-share
// report: how many blocks in [BucketStart, BucketEnd] were attributed to PoolTag.
// PoolTag is either a real pool_tag value, the literal string "unknown" (blocks with a
// NULL pool_tag - unattributed), or the literal string "other" (blocks attributed to a
// real pool tag that didn't make the top-N cut for the queried range, see
// PoolShareBucketCounts' topN parameter). This is a "long" row shape (one row per
// bucket+pool combination) rather than AlgoBucketRow's fixed-column shape, because the
// set of pool tags is open-ended/data-dependent while the four pow-algo values are not.
type PoolShareBucketRow struct {
	BucketStart uint64 `json:"bucket_start"`
	BucketEnd   uint64 `json:"bucket_end"`
	PoolTag     string `json:"pool_tag"`
	Count       int64  `json:"count"`
}

// poolExpression is shared by the overview, counts, rewards and drill-down.
// Escape literal reserved labels (including the escape prefix) injectively.
func poolExpression(args *[]any, mappings []PoolTagMapping) string {
	var sql strings.Builder
	sql.WriteString("CASE WHEN pool_tag IS NULL THEN NULL ")
	for _, m := range mappings {
		*args = append(*args, m.MatchPrefix, m.CanonicalName)
		fmt.Fprintf(&sql, "WHEN starts_with(pool_tag,$%d) THEN $%d::text ", len(*args)-1, len(*args))
	}
	sql.WriteString("WHEN pool_tag IN ('other','unknown') OR starts_with(pool_tag,'tag:') THEN 'tag:'||pool_tag ELSE pool_tag END")
	return sql.String()
}

// PoolShareBucketCounts groups blocks in [fromHeight, toHeight] (inclusive) into the
// same height buckets as AlgoBucketCounts, and within each bucket counts how many
// blocks were mined by each pool_tag - after first folding pool_tag through mappings
// (see PoolTagMapping's doc comment): any pool_tag matching a mapping entry's
// MatchPrefix is counted under that entry's CanonicalName instead of its own raw
// pool_tag, so e.g. every WUFJagtech* / WUF  Ahri   -shaped tag can land in one
// "Jagtech" series rather than one series per physical node. mappings may be nil/empty
// to disable this folding entirely (pre-mapping behavior).
//
// To keep the result (and any legend built from it) bounded, only the topN mapped
// tags by total block count over the whole queried range are kept as their own series;
// every other non-null mapped tag is folded into a single "other" series, and NULL
// pool_tag (unattributed blocks) is always its own "unknown" series regardless of
// topN. topN is a caller-supplied cap (the analysis HTTP handlers default to 8, chosen
// as a reasonable legend size for a chart embedded at normal page width - see
// internal/server/analysis.go) rather than hardcoded here, so callers can tune it.
//
// As with AlgoBucketCounts, all aggregation (mapping, bucketing, top-N ranking,
// grouping) happens Postgres-side via a CTE + GROUP BY - raw block rows are never
// pulled into Go to aggregate here. Results are ordered by bucket_start, then pool_tag,
// ascending. bucketSize must be > 0 and topN must be >= 0 (0 means every non-null
// mapped tag folds into "other").
func (d *DB) PoolShareBucketCounts(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64, topN int, mappings []PoolTagMapping) ([]PoolShareBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: pool share bucket counts: bucket size must be > 0")
	}
	if topN < 0 {
		return nil, fmt.Errorf("db: pool share bucket counts: topN must be >= 0")
	}

	// args starts with the 4 fixed positional params ($1 bucketSize, $2 from,
	// $3 to, $4 topN); each mapping entry then appends its own (LIKE pattern,
	// canonical name) pair as two more params, referenced by position in the CASE
	// expression built below.
	args := []interface{}{bucketSize, fromHeight, toHeight, topN}
	mapped := poolExpression(&args, mappings)
	query := fmt.Sprintf(`
		WITH mapped AS (
			SELECT
				height,
				%s AS mapped_tag
			FROM blocks
			WHERE height BETWEEN $2 AND $3
		),
		top_pools AS (
			SELECT mapped_tag
			FROM mapped
			WHERE mapped_tag IS NOT NULL
			GROUP BY mapped_tag
			ORDER BY COUNT(*) DESC,mapped_tag ASC
			LIMIT $4
		),
		classified AS (
			SELECT
				(height / $1) * $1 AS bucket_start,
				CASE
					WHEN mapped_tag IS NULL THEN 'unknown'
					WHEN mapped_tag IN (SELECT mapped_tag FROM top_pools) THEN mapped_tag
					ELSE 'other'
				END AS pool_key
			FROM mapped
		)
		SELECT bucket_start, pool_key, COUNT(*) AS block_count
		FROM classified
		GROUP BY bucket_start, pool_key
		ORDER BY bucket_start ASC, pool_key ASC
	`, mapped)

	rows, err := d.reader(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("db: pool share bucket counts: %w", err)
	}
	defer rows.Close()

	var out []PoolShareBucketRow
	for rows.Next() {
		var r PoolShareBucketRow
		if err := rows.Scan(&r.BucketStart, &r.PoolTag, &r.Count); err != nil {
			return nil, fmt.Errorf("db: pool share bucket counts: scan: %w", err)
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// AlgoBucketCountsForPool includes a true zero for a covered bucket where
// the selected known family mined nothing. Unknown selections return no rows.
func (d *DB) AlgoBucketCountsForPool(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64, mappings []PoolTagMapping, canonicalName string) ([]AlgoBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: algo bucket counts for pool: bucket size must be > 0")
	}
	if canonicalName == "" {
		return nil, fmt.Errorf("db: algo bucket counts for pool: canonicalName must be non-empty")
	}

	args := []any{bucketSize, fromHeight, toHeight, canonicalName}
	mapped := poolExpression(&args, mappings)
	query := fmt.Sprintf(`WITH scoped AS (
 SELECT (height/$1)*$1 AS bucket_start,pow_algo,COALESCE(%s,'unknown')=$4 AS selected
 FROM blocks WHERE height BETWEEN $2 AND $3
 )
 SELECT bucket_start,
 COUNT(*) FILTER(WHERE selected AND pow_algo='RXM'),
 COUNT(*) FILTER(WHERE selected AND pow_algo='RXT'),
 COUNT(*) FILTER(WHERE selected AND pow_algo='C29'),
 COUNT(*) FILTER(WHERE selected AND pow_algo='SHA3X')
 FROM scoped WHERE EXISTS(SELECT 1 FROM scoped WHERE selected)
 GROUP BY bucket_start ORDER BY bucket_start`, mapped)
	rows, err := d.reader(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("db: algo bucket counts for pool: %w", err)
	}
	defer rows.Close()

	var out []AlgoBucketRow
	for rows.Next() {
		var r AlgoBucketRow
		if err := rows.Scan(&r.BucketStart, &r.RXM, &r.RXT, &r.C29, &r.SHA3X); err != nil {
			return nil, fmt.Errorf("db: algo bucket counts for pool: scan: %w", err)
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// RewardBucketRow is one row of the height-bucketed reward-by-algo aggregation report:
// a [BucketStart, BucketEnd] inclusive height range, plus the SUM of
// reward_micro_minotari (raw MicroMinotari, see migrations/0008_reward_micro_minotari
// .up.sql) for blocks in that range attributed to each of the four known
// internal/poolattr.PowAlgo values. Structurally identical to AlgoBucketRow, just
// summing a value column instead of counting rows - see RewardBucketCountsByAlgo.
type RewardBucketRow struct {
	BucketStart  uint64 `json:"bucket_start"`
	BucketEnd    uint64 `json:"bucket_end"`
	RXM          uint64 `json:"rxm"`
	RXT          uint64 `json:"rxt"`
	C29          uint64 `json:"c29"`
	SHA3X        uint64 `json:"sha3x"`
	RXMUnknown   int64  `json:"rxm_unknown,omitempty"`
	RXTUnknown   int64  `json:"rxt_unknown,omitempty"`
	C29Unknown   int64  `json:"c29_unknown,omitempty"`
	SHA3XUnknown int64  `json:"sha3x_unknown,omitempty"`
}

// RewardBucketCountsByAlgo groups blocks in [fromHeight, toHeight] (inclusive) into the
// same height buckets as AlgoBucketCounts and, per bucket, sums reward_micro_minotari
// separately for each of the four known pow_algo values via FILTER-clause conditional
// SUM (mirrors AlgoBucketCounts' FILTER pattern exactly, substituting
// SUM(reward_micro_minotari) for COUNT(*)), aggregated entirely in Postgres. A blocks
// with reward_micro_minotari = 0 (no coinbase, or a BulletProofPlus-hidden reward - see
// the migration's doc comment) simply contributes 0 to its bucket/algo's sum, same as
// any other real 0 value would - this method has no way to distinguish "unknown" zeros
// from genuine zeros, by design (see the migration for why). bucketSize must be > 0.
func (d *DB) RewardBucketCountsByAlgo(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64) ([]RewardBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: reward bucket counts by algo: bucket size must be > 0")
	}

	rows, err := d.reader(ctx).Query(ctx, `
		SELECT
			(height / $1) * $1 AS bucket_start,
			COALESCE(SUM(reward_micro_minotari) FILTER (WHERE pow_algo = 'RXM'), 0)   AS rxm,
			COALESCE(SUM(reward_micro_minotari) FILTER (WHERE pow_algo = 'RXT'), 0)   AS rxt,
			COALESCE(SUM(reward_micro_minotari) FILTER (WHERE pow_algo = 'C29'), 0)   AS c29,
			COALESCE(SUM(reward_micro_minotari) FILTER (WHERE pow_algo = 'SHA3X'), 0) AS sha3x,
COUNT(*) FILTER (WHERE reward_micro_minotari=0 AND pow_algo='RXM'),
COUNT(*) FILTER (WHERE reward_micro_minotari=0 AND pow_algo='RXT'),
COUNT(*) FILTER (WHERE reward_micro_minotari=0 AND pow_algo='C29'),
COUNT(*) FILTER (WHERE reward_micro_minotari=0 AND pow_algo='SHA3X')
		FROM blocks
		WHERE height BETWEEN $2 AND $3
		GROUP BY bucket_start
		ORDER BY bucket_start ASC
	`, bucketSize, fromHeight, toHeight)
	if err != nil {
		return nil, fmt.Errorf("db: reward bucket counts by algo: %w", err)
	}
	defer rows.Close()

	var out []RewardBucketRow
	for rows.Next() {
		var r RewardBucketRow
		if err := rows.Scan(&r.BucketStart, &r.RXM, &r.RXT, &r.C29, &r.SHA3X, &r.RXMUnknown, &r.RXTUnknown, &r.C29Unknown, &r.SHA3XUnknown); err != nil {
			return nil, fmt.Errorf("db: reward bucket counts by algo: scan: %w", err)
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// RewardPoolBucketRow is one (bucket, pool) row of the height-bucketed reward-by-pool
// report: the SUM of reward_micro_minotari for blocks in [BucketStart, BucketEnd]
// attributed to PoolTag. PoolTag follows the exact same "unknown"/"other"/real-tag
// convention as PoolShareBucketRow (see that type's doc comment) - this is the same
// "long" row shape for the same reason (an open-ended, data-dependent pool_tag set).
type RewardPoolBucketRow struct {
	BucketStart uint64 `json:"bucket_start"`
	BucketEnd   uint64 `json:"bucket_end"`
	PoolTag     string `json:"pool_tag"`
	Reward      uint64 `json:"reward"`
	Unknown     int64  `json:"unknown,omitempty"`
}

// RewardBucketCountsByPool is PoolShareBucketCounts's exact mapping/topN/bucketing
// mechanism (see that method's doc comment for the full rationale, which applies
// unchanged here), but summing reward_micro_minotari per bucket+pool instead of
// counting blocks - the only difference is the final SELECT's aggregate expression
// (SUM instead of COUNT) and its FROM clause pulling reward_micro_minotari through the
// mapped/classified CTEs. topN ranking is still by block COUNT (not by summed reward)
// deliberately, so the top-N pool selection is identical between the pool-share and
// rewards-by-pool views - a pool's "top" status shouldn't flip depending on which
// metric happens to be charted. bucketSize must be > 0 and topN must be >= 0.
func (d *DB) RewardBucketCountsByPool(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64, topN int, mappings []PoolTagMapping) ([]RewardPoolBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: reward bucket counts by pool: bucket size must be > 0")
	}
	if topN < 0 {
		return nil, fmt.Errorf("db: reward bucket counts by pool: topN must be >= 0")
	}

	// args/caseClauses construction mirrors PoolShareBucketCounts exactly - see that
	// method's doc comment for why this is built dynamically per mapping entry.
	args := []interface{}{bucketSize, fromHeight, toHeight, topN}
	mapped := poolExpression(&args, mappings)
	query := fmt.Sprintf(`
		WITH mapped AS (
			SELECT
				height,
				reward_micro_minotari,
				%s AS mapped_tag
			FROM blocks
			WHERE height BETWEEN $2 AND $3
		),
		top_pools AS (
			SELECT mapped_tag
			FROM mapped
			WHERE mapped_tag IS NOT NULL
			GROUP BY mapped_tag
			ORDER BY COUNT(*) DESC,mapped_tag ASC
			LIMIT $4
		),
		classified AS (
			SELECT
				(height / $1) * $1 AS bucket_start,
				reward_micro_minotari,
				CASE
					WHEN mapped_tag IS NULL THEN 'unknown'
					WHEN mapped_tag IN (SELECT mapped_tag FROM top_pools) THEN mapped_tag
					ELSE 'other'
				END AS pool_key
			FROM mapped
		)
		SELECT bucket_start, pool_key, SUM(reward_micro_minotari) AS total_reward, COUNT(*) FILTER (WHERE reward_micro_minotari=0)
		FROM classified
		GROUP BY bucket_start, pool_key
		ORDER BY bucket_start ASC, pool_key ASC
	`, mapped)

	rows, err := d.reader(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("db: reward bucket counts by pool: %w", err)
	}
	defer rows.Close()

	var out []RewardPoolBucketRow
	for rows.Next() {
		var r RewardPoolBucketRow
		if err := rows.Scan(&r.BucketStart, &r.PoolTag, &r.Reward, &r.Unknown); err != nil {
			return nil, fmt.Errorf("db: reward bucket counts by pool: scan: %w", err)
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// UnmappedPoolTags suggests at most 100 recent literal tags. The drill-down
// also accepts an explicit label outside this bounded suggestion list.
func (d *DB) UnmappedPoolTags(ctx context.Context, mappings []PoolTagMapping) ([]string, error) {
	var args []any
	expr := poolExpression(&args, mappings)
	var names []string
	for _, m := range mappings {
		names = append(names, m.CanonicalName)
	}
	args = append(args, names)
	query := fmt.Sprintf(`WITH recent AS (SELECT pool_tag FROM blocks ORDER BY height DESC LIMIT 10000),
 mapped AS (SELECT %s AS label FROM recent)
 SELECT DISTINCT label FROM mapped WHERE label IS NOT NULL AND NOT(label=ANY(coalesce($%d::text[],'{}'))) ORDER BY label LIMIT 100`, expr, len(args))
	rows, err := d.reader(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("db: unmapped pool tags: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var tag string
		if err := rows.Scan(&tag); err != nil {
			return nil, fmt.Errorf("db: unmapped pool tags: scan: %w", err)
		}
		out = append(out, tag)
	}
	return out, rows.Err()
}

// BlockTimeBucketRow is one row of the height-bucketed block-time report: the
// mean/median/sample-stddev/max inter-block time (seconds) for blocks in [BucketStart,
// BucketEnd] that have a usable predecessor, plus how many blocks in that bucket
// actually contributed a sample. MeanSeconds/MedianSeconds/StdDevSeconds/MaxSeconds are
// all nil if the bucket had zero usable samples (e.g. every block in it hit a
// predecessor gap - see BlockTimeDeltaBuckets), matching BlockTimeSummaryRow's
// nil-when-zero-samples convention. Note the block-time chart itself (see
// internal/analysis.BlockTime) only plots MedianSeconds, for robustness against
// outliers - the mean/stddev/max fields here exist for the per-bucket data table
// (internal/server's newBlockTimeBucketTableView), not the chart.
type BlockTimeBucketRow struct {
	BucketStart   uint64   `json:"bucket_start"`
	BucketEnd     uint64   `json:"bucket_end"`
	MeanSeconds   *float64 `json:"mean_seconds"`
	MedianSeconds *float64 `json:"median_seconds"`
	StdDevSeconds *float64 `json:"stddev_seconds"`
	MaxSeconds    *int64   `json:"max_seconds"`
	SampleCount   int64    `json:"sample_count"`
}

// Read one extra height to include the first in-range delta. Check both
// height and parent hash before using the ordered predecessor. An unbounded
// self-join can scan the entire chain even for a small recent window.
// Preserve fractional precision before converting the aggregates to float64.
// For large deviations PostgreSQL rounds STDDEV_SAMP(bigint) to as few
// as eight fractional digits even when all deltas are exact seconds.
const blockTimeDeltasCTE = `
 WITH adjacent AS (
  SELECT height, "timestamp", prev_hash,
         lag(height) OVER w AS prev_height,
         lag(hash) OVER w AS indexed_parent,
         lag("timestamp") OVER w AS prev_time
  FROM blocks
  WHERE height BETWEEN $1::bigint - 1 AND $2
  WINDOW w AS (ORDER BY height)
 ), deltas AS (
  SELECT height, CASE WHEN prev_height=height-1 AND indexed_parent=prev_hash
                       THEN "timestamp"-prev_time END AS delta_seconds
  FROM adjacent WHERE height >= $1
 )
`

// BlockTimeDeltaBuckets groups blocks in [fromHeight, toHeight] (inclusive) into the same
// height buckets as AlgoBucketCounts, and within each bucket computes mean/median/sample
// standard deviation/max inter-block time (using the exact same aggregate expressions as
// BlockTimeSummary: AVG, PERCENTILE_CONT(0.5), STDDEV_SAMP, MAX, all computed
// server-side), plus the sample count. The chart built from this data
// (internal/analysis.BlockTime) only plots MedianSeconds, not the mean/stddev/max -
// block times have a long right tail (network blips, indexer catch-up gaps, occasional
// multi-minute stretches) that would otherwise skew a mean upward and make the chart
// look noisier than the typical block cadence actually is, so median is what's chosen
// for the chart's robustness to those outliers. The mean/stddev/max fields exist for
// the per-bucket data table instead (see internal/server's newBlockTimeBucketTableView),
// mirroring the full breakdown BlockTimeSummary already provides for the page-wide
// stat-card panel. bucketSize must be > 0.
func (d *DB) BlockTimeDeltaBuckets(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64) ([]BlockTimeBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: block time delta buckets: bucket size must be > 0")
	}

	rows, err := d.reader(ctx).Query(ctx, blockTimeDeltasCTE+`
		SELECT
			(height / $3) * $3 AS bucket_start,
			AVG(delta_seconds::numeric(40,20)) AS mean_seconds,
			PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY delta_seconds) AS median_seconds,
			STDDEV_SAMP(delta_seconds::numeric(40,20)) AS stddev_seconds,
			MAX(delta_seconds) AS max_seconds,
			COUNT(delta_seconds) AS sample_count
		FROM deltas
		GROUP BY bucket_start
		ORDER BY bucket_start ASC
	`, fromHeight, toHeight, bucketSize)
	if err != nil {
		return nil, fmt.Errorf("db: block time delta buckets: %w", err)
	}
	defer rows.Close()

	var out []BlockTimeBucketRow
	for rows.Next() {
		var r BlockTimeBucketRow
		if err := rows.Scan(&r.BucketStart, &r.MeanSeconds, &r.MedianSeconds, &r.StdDevSeconds, &r.MaxSeconds, &r.SampleCount); err != nil {
			return nil, fmt.Errorf("db: block time delta buckets: scan: %w", err)
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// BlockTimeSummaryRow holds mean/median/stddev/max inter-block-time (seconds) over a
// queried height range, plus how many blocks actually contributed a sample (blocks
// whose predecessor row was missing - an indexing gap - are excluded, see
// blockTimeDeltasCTE). All of Mean/Median/StdDev/Max are nil when SampleCount is 0.
type BlockTimeSummaryRow struct {
	Mean        *float64
	Median      *float64
	StdDev      *float64
	Max         *int64
	SampleCount int64
}

// BlockTimeSummary computes summary statistics (mean, median, sample standard deviation,
// max) of inter-block time over blocks in [fromHeight, toHeight] (inclusive), for the
// plain-HTML stat-card panel next to the block-time chart. Like BlockTimeDeltaBuckets,
// this reuses blockTimeDeltasCTE so a block with a missing predecessor is excluded from
// every statistic rather than causing a NULL-propagation crash.
func (d *DB) BlockTimeSummary(ctx context.Context, fromHeight, toHeight uint64) (BlockTimeSummaryRow, error) {
	var r BlockTimeSummaryRow
	err := d.reader(ctx).QueryRow(ctx, blockTimeDeltasCTE+`
		SELECT
			AVG(delta_seconds::numeric(40,20)),
			PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY delta_seconds),
			STDDEV_SAMP(delta_seconds::numeric(40,20)),
			MAX(delta_seconds),
			COUNT(delta_seconds)
		FROM deltas
	`, fromHeight, toHeight).Scan(&r.Mean, &r.Median, &r.StdDev, &r.Max, &r.SampleCount)
	if err != nil {
		return BlockTimeSummaryRow{}, fmt.Errorf("db: block time summary: %w", err)
	}
	return r, nil
}

// DifficultyBucketRow is one row of the height-bucketed average-difficulty report: for
// blocks in [BucketStart, BucketEnd], the mean `difficulty` column value computed
// separately per pow_algo (RXM/RXT/C29/SHA3X), mirroring AlgoBucketRow's fixed-column
// per-algo shape rather than blending all four algos' difficulties into one meaningless
// average. RXM/RXT/C29/SHA3X difficulties differ by orders of magnitude and measure
// entirely different, non-comparable proof-of-work spaces, so a single blended average
// across all of them has no real-world interpretation - see AlgoBucketRow's doc comment
// for the same per-algo-column precedent this mirrors.
//
// Difficulty is used directly as a hashrate proxy (difficulty is proportional to
// expected hashes-per-block; hashrate = difficulty / block_time, but this repo's blocks
// table - and the upstream go-tari-grpc-lib v3.2.0 BlockHeader proto it's decomposed
// from - carries no per-network target-block-time field, so a literal hashrate figure
// isn't derivable from indexed data alone). A per-algo difficulty-over-height chart is
// the intended stand-in; see internal/server/analysis.go's difficulty handler.
//
// Both representations are nil when no known raw target contributed.
// The numeric fields are approximations for existing clients and plots.
// The decimal strings carry means rounded directly to two decimal places.
type DifficultyBucketRow struct {
	BucketStart  uint64   `json:"bucket_start"`
	BucketEnd    uint64   `json:"bucket_end"`
	RXM          *float64 `json:"rxm"`
	RXT          *float64 `json:"rxt"`
	C29          *float64 `json:"c29"`
	SHA3X        *float64 `json:"sha3x"`
	RXMDecimal   *string  `json:"rxm_decimal"`
	RXTDecimal   *string  `json:"rxt_decimal"`
	C29Decimal   *string  `json:"c29_decimal"`
	SHA3XDecimal *string  `json:"sha3x_decimal"`
}

// DifficultyBucketAvg averages known raw targets per algorithm in aligned
// height buckets. PostgreSQL sums numeric values exactly. Keep the integer
// sums and counts separate until rounding to avoid losing the fractional
// part of large means in AVG(numeric) or converting to float before display.
func (d *DB) DifficultyBucketAvg(ctx context.Context, bucketSize uint64, fromHeight, toHeight uint64) ([]DifficultyBucketRow, error) {
	if bucketSize == 0 {
		return nil, fmt.Errorf("db: difficulty bucket avg: bucket size must be > 0")
	}

	rows, err := d.reader(ctx).Query(ctx, `
		SELECT
			(height / $1) * $1 AS bucket_start,
			(SUM(difficulty) FILTER (WHERE pow_algo='RXM'))::text,
			COUNT(*) FILTER (WHERE pow_algo='RXM' AND difficulty<>0),
			(SUM(difficulty) FILTER (WHERE pow_algo='RXT'))::text,
			COUNT(*) FILTER (WHERE pow_algo='RXT' AND difficulty<>0),
			(SUM(difficulty) FILTER (WHERE pow_algo='C29'))::text,
			COUNT(*) FILTER (WHERE pow_algo='C29' AND difficulty<>0),
			(SUM(difficulty) FILTER (WHERE pow_algo='SHA3X'))::text,
			COUNT(*) FILTER (WHERE pow_algo='SHA3X' AND difficulty<>0)
		FROM blocks
		WHERE height BETWEEN $2 AND $3
		GROUP BY bucket_start
		ORDER BY bucket_start ASC
	`, bucketSize, fromHeight, toHeight)
	if err != nil {
		return nil, fmt.Errorf("db: difficulty bucket avg: %w", err)
	}
	defer rows.Close()

	var out []DifficultyBucketRow
	for rows.Next() {
		var r DifficultyBucketRow
		var rxm, rxt, c29, sha3x targetAggregate
		if err := rows.Scan(&r.BucketStart, &rxm.sum, &rxm.known, &rxt.sum, &rxt.known,
			&c29.sum, &c29.known, &sha3x.sum, &sha3x.known); err != nil {
			return nil, fmt.Errorf("db: difficulty bucket avg: scan: %w", err)
		}
		if r.RXM, r.RXMDecimal, err = rxm.mean(); err != nil {
			return nil, err
		}
		if r.RXT, r.RXTDecimal, err = rxt.mean(); err != nil {
			return nil, err
		}
		if r.C29, r.C29Decimal, err = c29.mean(); err != nil {
			return nil, err
		}
		if r.SHA3X, r.SHA3XDecimal, err = sha3x.mean(); err != nil {
			return nil, err
		}
		r.BucketEnd = r.BucketStart + bucketSize - 1
		out = append(out, r)
	}
	return out, rows.Err()
}

// MempoolSnapshot is the row shape for the `mempool_snapshots` table: one row per poll
// tick of the base node's live aggregate mempool stats (see
// tari_generated.MempoolStatsResponse / internal/nodeclient.Client.GetMempoolStats),
// taken by cmd/mempool-poller's Poller (internal/mempoolpoller.Poller). This is an
// aggregate-only snapshot - one row summarizes the *entire* mempool at SnapshotTime -
// not one row per pending transaction; see migrations/0006_mempool_snapshots.up.sql for
// why per-transaction mempool detail is never persisted anywhere in this schema.
type MempoolSnapshot struct {
	ID                int64
	SnapshotTime      time.Time
	UnconfirmedTxs    int32
	ReorgTxs          int32
	UnconfirmedWeight int64
}

func (s MempoolSnapshot) validate() error {
	if s.UnconfirmedTxs < 0 || s.ReorgTxs < 0 || s.UnconfirmedWeight < 0 {
		return fmt.Errorf("db: negative mempool observation")
	}
	return nil
}

// InsertMempoolSnapshot inserts one new mempool_snapshots row. Unlike UpsertBlock, this
// is a plain INSERT with no ON CONFLICT/upsert-on-key: every poll tick is a distinct
// point-in-time observation with no natural key to upsert against, and duplicate or
// out-of-order snapshot_time values across ticks are expected and fine (analysis
// queries group by time range, not by a unique identity - see
// migrations/0006_mempool_snapshots.up.sql).
func (d *DB) InsertMempoolSnapshot(ctx context.Context, s MempoolSnapshot) error {
	if err := s.validate(); err != nil {
		return err
	}
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO mempool_snapshots (snapshot_time, unconfirmed_txs, reorg_txs, unconfirmed_weight)
		VALUES ($1, $2, $3, $4)
	`, s.SnapshotTime, s.UnconfirmedTxs, s.ReorgTxs, s.UnconfirmedWeight)
	if err != nil {
		return fmt.Errorf("db: insert mempool snapshot: %w", err)
	}
	return nil
}

// ListMempoolSnapshots returns mempool_snapshots rows ordered by snapshot_time
// ascending, optionally bounded to snapshot_time in [from, to] (inclusive on both
// ends). Either bound may be nil to leave that side unbounded - from == nil && to ==
// nil returns every stored snapshot.
func (d *DB) ListMempoolSnapshots(ctx context.Context, from, to *time.Time) ([]MempoolSnapshot, error) {
	return d.listMempoolSnapshots(ctx, from, to, nil)
}

func (d *DB) ListMempoolSnapshotsLimited(ctx context.Context, from, to *time.Time, limit int) ([]MempoolSnapshot, error) {
	if limit < 1 {
		return nil, fmt.Errorf("db: invalid snapshot limit")
	}
	return d.listMempoolSnapshots(ctx, from, to, &limit)
}

// Keep the time index usable for a prepared query even with optional bounds.
const mempoolHistorySQL = `
    SELECT id, snapshot_time, unconfirmed_txs, reorg_txs, unconfirmed_weight
    FROM mempool_snapshots
    WHERE snapshot_time BETWEEN coalesce($1::timestamptz,'-infinity'::timestamptz)
                            AND coalesce($2::timestamptz,'infinity'::timestamptz)
    ORDER BY snapshot_time ASC,id ASC LIMIT $3`

func (d *DB) listMempoolSnapshots(ctx context.Context, from, to *time.Time, limit *int) ([]MempoolSnapshot, error) {
	rows, err := d.reader(ctx).Query(ctx, mempoolHistorySQL, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list mempool snapshots: %w", err)
	}
	defer rows.Close()

	var out []MempoolSnapshot
	for rows.Next() {
		var s MempoolSnapshot
		if err := rows.Scan(&s.ID, &s.SnapshotTime, &s.UnconfirmedTxs, &s.ReorgTxs, &s.UnconfirmedWeight); err != nil {
			return nil, fmt.Errorf("db: list mempool snapshots: scan: %w", err)
		}
		if err := s.validate(); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// PoolCountRow is one row of the "how many of the most recent N blocks were mined by
// each pool" breakdown - see RecentBlocksStats. PoolTag is either a real
// (mapping-folded, see PoolTagMapping) pool_tag value or the literal string "unknown"
// for a NULL pool_tag, matching PoolShareBucketRow's convention. Unlike
// PoolShareBucketCounts, there is no topN/"other" folding here - the last-100-blocks
// sample is small enough that every distinct (mapped) pool tag present is returned as
// its own row.
type PoolCountRow struct {
	PoolTag string
	Count   int64
}

// AlgoCountRow is one row of the "how many of the most recent N blocks were mined on
// each pow-algo" breakdown - see RecentBlocksStats. AvgDifficulty is the mean
// `difficulty` column value over just this algo's blocks within that same sample.
type AlgoCountRow struct {
	Algo                 string
	Count                int64
	AvgDifficulty        float64
	AvgDifficultyDecimal *string
}

// RecentBlocksStats is the front-page "at a glance" snapshot over the most recently
// indexed limit blocks (by height descending): a pool-tag breakdown and a pow-algo
// breakdown (the latter including a per-algo average difficulty, see AlgoCountRow).
// SampleCount is how many blocks actually contributed (== limit once at least that
// many blocks are indexed, less before then, 0 on an empty table).
type RecentBlocksStats struct {
	Pools       []PoolCountRow
	Algos       []AlgoCountRow
	SampleCount int64
}

// CurrentDifficultyRow is one row of CurrentDifficultyPerAlgo's result: the single
// most-recently-indexed block for one pow-algo, and the `difficulty` value it carries.
// Because each of RXM/RXT/C29/SHA3X runs its own independent difficulty-adjustment
// window (each is its own algo-specific chain of accepted blocks), the difficulty
// stamped on that algo's latest block IS the live current target a miner on that algo
// needs to hit right now - unlike AlgoCountRow.AvgDifficulty (RecentBlocksStats), which
// smooths over the last N blocks across all algos and lags behind the live target.
type CurrentDifficultyRow struct {
	Algo       string
	Difficulty uint64
	Height     int64

	// AdjustedDifficulty mirrors Block.AdjustedDifficulty for this same row - nil
	// means "not yet captured" for that block, never a real 0 (see
	// migrations/0010_adjusted_difficulty.up.sql).
	AdjustedDifficulty *uint64
}

// CurrentDifficultyPerAlgo probes one descending index range per supported
// algorithm. Seek to the first (algorithm ASC, height DESC) key at or
// beyond the requested name and check equality after LIMIT. A simple
// equality predicate can make the planner walk the entire height index
// backward for a missing algorithm, even with a composite index available.
func (d *DB) CurrentDifficultyPerAlgo(ctx context.Context) ([]CurrentDifficultyRow, error) {
	rows, err := d.reader(ctx).Query(ctx, `
		SELECT b.pow_algo,b.difficulty,b.height,b.adjusted_difficulty
 FROM (VALUES ('C29'),('RXM'),('RXT'),('SHA3X')) a(name)
 CROSS JOIN LATERAL (SELECT pow_algo,difficulty,height,adjusted_difficulty
   FROM blocks WHERE pow_algo>=a.name ORDER BY pow_algo ASC,height DESC LIMIT 1) b
 WHERE b.pow_algo=a.name
 ORDER BY b.pow_algo
	`)
	if err != nil {
		return nil, fmt.Errorf("db: current difficulty per algo: %w", err)
	}
	defer rows.Close()

	var out []CurrentDifficultyRow
	for rows.Next() {
		var r CurrentDifficultyRow
		if err := rows.Scan(&r.Algo, &r.Difficulty, &r.Height, &r.AdjustedDifficulty); err != nil {
			return nil, fmt.Errorf("db: current difficulty per algo: scan: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// DifficultySnapshot is the row shape for the `difficulty_snapshots` table: one row
// per (Algo, Height) pair actually observed by cmd/difficulty-poller
// (internal/difficultypoller.Poller), which polls CurrentDifficultyPerAlgo above (a
// cheap read of the already-indexed `blocks` table - no live base-node GRPC call) on a
// short interval and upserts a new row only when an algo's latest height has actually
// advanced. See migrations/0007_difficulty_snapshots.up.sql for the full rationale,
// including why (unlike MempoolSnapshot) this table keeps one row per real block
// rather than one row per poll tick.
type DifficultySnapshot struct {
	ID         int64
	Algo       string
	Height     int64
	Difficulty uint64
	RecordedAt time.Time

	// AdjustedDifficulty mirrors Block.AdjustedDifficulty/CurrentDifficultyRow's own
	// field (see those types' doc comments): nil means "not yet captured" for the
	// block this snapshot came from, never a real 0 (see
	// migrations/0010_adjusted_difficulty.up.sql).
	AdjustedDifficulty *uint64
}

// UpsertDifficultySnapshot replaces a corrected observation, skipping repeats.
func (d *DB) UpsertDifficultySnapshot(ctx context.Context, s DifficultySnapshot) (inserted bool, err error) {
	err = pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		st, err := snapshotCheckpoint(ctx, tx)
		if err != nil {
			return err
		}
		if st.Initialized {
			var current bool
			err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM blocks WHERE height=$1 AND pow_algo=$2 AND difficulty=$3 AND adjusted_difficulty IS NOT DISTINCT FROM $4)`, s.Height, s.Algo, s.Difficulty, s.AdjustedDifficulty).Scan(&current)
			if err != nil {
				return err
			}
			if !current {
				return ErrStaleChain
			}
		}
		tag, err := tx.Exec(ctx, `
 INSERT INTO difficulty_snapshots (algo, height, difficulty, adjusted_difficulty, recorded_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (algo, height) DO UPDATE SET difficulty=EXCLUDED.difficulty,
 adjusted_difficulty=EXCLUDED.adjusted_difficulty, recorded_at=EXCLUDED.recorded_at
 WHERE EXCLUDED.recorded_at>=difficulty_snapshots.recorded_at AND
 (difficulty_snapshots.difficulty,difficulty_snapshots.adjusted_difficulty) IS DISTINCT FROM
 (EXCLUDED.difficulty,EXCLUDED.adjusted_difficulty)
 `, s.Algo, s.Height, s.Difficulty, s.AdjustedDifficulty, s.RecordedAt)
		if err != nil {
			return fmt.Errorf("db: upsert difficulty snapshot: %w", err)
		}
		inserted = tag.RowsAffected() > 0
		return nil
	})
	return inserted, err
}

// LatestDifficultySnapshots returns the highest recorded height per algorithm.
func (d *DB) LatestDifficultySnapshots(ctx context.Context) ([]DifficultySnapshot, error) {
	rows, err := d.reader(ctx).Query(ctx, `
		SELECT DISTINCT ON (algo) id, algo, height, difficulty, adjusted_difficulty, recorded_at
		FROM difficulty_snapshots
		ORDER BY algo, height DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("db: latest difficulty snapshots: %w", err)
	}
	defer rows.Close()

	var out []DifficultySnapshot
	for rows.Next() {
		var s DifficultySnapshot
		if err := rows.Scan(&s.ID, &s.Algo, &s.Height, &s.Difficulty, &s.AdjustedDifficulty, &s.RecordedAt); err != nil {
			return nil, fmt.Errorf("db: latest difficulty snapshots: scan: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// TemplateDifficultySnapshot is the row shape for the `template_difficulty_snapshots`
// table: one row per (Algo, Height) pair actually observed by
// cmd/template-difficulty-poller (internal/templatepoller.Poller), which polls the
// LIVE base-node daemon's block-template RPC (GetNewBlockTemplate, via
// internal/nodeclient - not this repo's already-indexed `blocks` table) on a short
// interval and upserts a new row per (algo, height) it observes. This is the
// forward-looking counterpart to DifficultySnapshot above: DifficultySnapshot's
// Height/Difficulty describe a block that was ALREADY MINED (read from `blocks`);
// TemplateDifficultySnapshot's Height/TargetDifficulty describe the NEXT block an algo
// hasn't mined yet (read straight off the live daemon). See
// migrations/0009_template_difficulty_snapshots.up.sql for the full rationale.
type TemplateDifficultySnapshot struct {
	ParentHash       string
	ID               int64
	Algo             string
	Height           int64
	TargetDifficulty uint64
	Reward           uint64
	RecordedAt       time.Time
}

// UpsertTemplateDifficultySnapshot refreshes the observation time on every
// successful poll. Return true only for a newly inserted height.
func (d *DB) UpsertTemplateDifficultySnapshot(ctx context.Context, s TemplateDifficultySnapshot) (inserted bool, err error) {
	err = pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		st, err := snapshotCheckpoint(ctx, tx)
		if err != nil {
			return err
		}
		if st.Initialized && (s.Height != int64(st.Height)+1 || s.ParentHash != st.Hash) {
			return ErrStaleChain
		}
		err = tx.QueryRow(ctx, `INSERT INTO template_difficulty_snapshots AS old
 (algo,height,target_difficulty,reward,recorded_at,parent_hash)
 VALUES ($1,$2,$3,$4,$5,$6)
 ON CONFLICT(algo,height) DO UPDATE SET target_difficulty=excluded.target_difficulty,
 reward=excluded.reward,recorded_at=excluded.recorded_at,parent_hash=excluded.parent_hash
 WHERE excluded.recorded_at>=old.recorded_at RETURNING xmax=0`, s.Algo, s.Height, s.TargetDifficulty, s.Reward, s.RecordedAt, s.ParentHash).Scan(&inserted)
		return err
	})
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("db: upsert template snapshot: %w", err)
	}
	return inserted, nil
}

// CurrentTemplates exposes only fresh observations for exactly the current parent.
func (d *DB) CurrentTemplates(ctx context.Context, height uint64, parent string, since time.Time) ([]TemplateDifficultySnapshot, error) {
	rows, err := d.reader(ctx).Query(ctx, `SELECT id,algo,height,target_difficulty,reward,recorded_at,parent_hash FROM template_difficulty_snapshots
 WHERE height=$1 AND parent_hash=$2 AND recorded_at BETWEEN $3 AND now()+interval '5 seconds' ORDER BY algo`, height+1, parent, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TemplateDifficultySnapshot
	for rows.Next() {
		var t TemplateDifficultySnapshot
		if err := rows.Scan(&t.ID, &t.Algo, &t.Height, &t.TargetDifficulty, &t.Reward, &t.RecordedAt, &t.ParentHash); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// LatestTemplateDifficultySnapshots returns, for each algo present in
// template_difficulty_snapshots, the row with the highest height (DISTINCT ON (algo) +
// ORDER BY algo, height DESC) - the live "current template difficulty per algo" view
// reads this rather than hitting the base-node daemon directly on every render,
// mirroring LatestDifficultySnapshots' exact query shape.
func (d *DB) LatestTemplateDifficultySnapshots(ctx context.Context) ([]TemplateDifficultySnapshot, error) {
	rows, err := d.reader(ctx).Query(ctx, `
		SELECT DISTINCT ON (algo) id, algo, height, target_difficulty, reward, recorded_at,parent_hash
		FROM template_difficulty_snapshots
		ORDER BY algo, height DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("db: latest template difficulty snapshots: %w", err)
	}
	defer rows.Close()

	var out []TemplateDifficultySnapshot
	for rows.Next() {
		var s TemplateDifficultySnapshot
		if err := rows.Scan(&s.ID, &s.Algo, &s.Height, &s.TargetDifficulty, &s.Reward, &s.RecordedAt, &s.ParentHash); err != nil {
			return nil, fmt.Errorf("db: latest template difficulty snapshots: scan: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// RecentBlocksStats computes the front-page pool/algo breakdown over the most recently
// indexed `limit` blocks (ORDER BY height DESC LIMIT limit), in a single round trip to
// Postgres: one CTE selects the candidate blocks (with pool_tag folded through
// mappings, the same LIKE-prefix mechanism PoolShareBucketCounts uses - see
// PoolTagMapping's doc comment), three more CTEs aggregate that same sample three
// different ways (per-pool count, per-algo count + per-algo avg difficulty, and the
// overall sample size), and the results are UNION ALL'd together with a `kind`
// discriminator column so the three different-shaped aggregates can travel back as one
// result set rather than three separate queries. All aggregation happens
// Postgres-side; raw block rows are never pulled into Go. limit must be > 0.
func (d *DB) RecentBlocksStats(ctx context.Context, limit int, mappings []PoolTagMapping) (RecentBlocksStats, error) {
	if limit <= 0 {
		return RecentBlocksStats{}, fmt.Errorf("db: recent blocks stats: limit must be > 0")
	}

	// args starts with the single fixed positional param ($1, the LIMIT); each
	// mapping entry then appends its own (LIKE pattern, canonical name) pair as two
	// more params, referenced by position in the CASE expression built below - same
	// pattern as PoolShareBucketCounts.
	args := []interface{}{limit}
	mapped := poolExpression(&args, mappings)
	query := fmt.Sprintf(`
		WITH recent AS (
			SELECT
				pow_algo,
				difficulty,
				COALESCE(%s,'unknown') AS mapped_pool
			FROM blocks
			ORDER BY height DESC
			LIMIT $1
		),
		pool_counts AS (
			SELECT 'pool' AS kind, mapped_pool AS key, COUNT(*) AS cnt, NULL::text AS target_sum, 0::bigint AS known
			FROM recent
			GROUP BY mapped_pool
		),
		algo_counts AS (
			SELECT 'algo' AS kind, pow_algo AS key, COUNT(*) AS cnt,
				SUM(difficulty)::text AS target_sum, COUNT(NULLIF(difficulty,0)) AS known
			FROM recent
			GROUP BY pow_algo
		),
		sample_size AS (
			SELECT 'sample' AS kind, 'n' AS key, COUNT(*) AS cnt, NULL::text AS target_sum, 0::bigint AS known
			FROM recent
		)
		SELECT kind, key, cnt, target_sum, known FROM pool_counts
		UNION ALL
		SELECT kind, key, cnt, target_sum, known FROM algo_counts
		UNION ALL
		SELECT kind, key, cnt, target_sum, known FROM sample_size
		ORDER BY kind, cnt DESC, key
	`, mapped)

	rows, err := d.reader(ctx).Query(ctx, query, args...)
	if err != nil {
		return RecentBlocksStats{}, fmt.Errorf("db: recent blocks stats: %w", err)
	}
	defer rows.Close()

	var out RecentBlocksStats
	for rows.Next() {
		var kind, key string
		var cnt int64
		var targets targetAggregate
		if err := rows.Scan(&kind, &key, &cnt, &targets.sum, &targets.known); err != nil {
			return RecentBlocksStats{}, fmt.Errorf("db: recent blocks stats: scan: %w", err)
		}
		switch kind {
		case "pool":
			out.Pools = append(out.Pools, PoolCountRow{PoolTag: key, Count: cnt})
		case "algo":
			approx, decimal, err := targets.mean()
			if err != nil {
				return RecentBlocksStats{}, err
			}
			row := AlgoCountRow{Algo: key, Count: cnt, AvgDifficultyDecimal: decimal}
			if approx != nil {
				row.AvgDifficulty = *approx
			}
			out.Algos = append(out.Algos, row)
		case "sample":
			out.SampleCount = cnt
		}
	}
	return out, rows.Err()
}
