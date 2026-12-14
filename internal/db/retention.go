package db

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	RetentionMempool      = "mempool"
	RetentionTemplates    = "templates"
	MaxRetentionBatch     = 10000
	DefaultRetentionBatch = 1000
)

type RetentionRequest struct {
	Feed   string    `json:"feed"`
	Before time.Time `json:"before"`
	Batch  int       `json:"batch"`
	Apply  bool      `json:"apply"`
}

// More is a lookahead at one extra eligible row in this transaction, never
// a full count or a guarantee about a subsequent preview.
type RetentionResult struct {
	RetentionRequest
	Selected int  `json:"selected"`
	Deleted  int  `json:"deleted"`
	More     bool `json:"more"`
}

var ErrRetentionRequest = errors.New("retention requires one supported feed, a cutoff at least 24h old and a batch of 1 to 10000")

func (r RetentionRequest) Validate(now time.Time) error {
	if (r.Feed != RetentionMempool && r.Feed != RetentionTemplates) || r.Batch < 1 || r.Batch > MaxRetentionBatch ||
		r.Before.IsZero() || r.Before.Year() < 1 || r.Before.After(now.Add(-24*time.Hour)) || r.Before.Nanosecond()%1000 != 0 {
		return ErrRetentionRequest
	}
	return nil
}

// Require an ordinary table with an immutable deletion boundary. A new
// cascade, trigger, rewrite rule, row policy or non-unique id needs review.
const retentionTargetSQL = `
 SELECT c.relkind='r' AND NOT c.relhassubclass AND NOT c.relispartition
   AND c.relnamespace=(SELECT relnamespace FROM pg_class WHERE oid='chain_state'::regclass)
   AND NOT c.relrowsecurity AND NOT c.relhasrules
   AND EXISTS (SELECT 1 FROM pg_constraint x JOIN pg_attribute a
               ON a.attrelid=c.oid AND a.attname='id' AND x.conkey=ARRAY[a.attnum]
               WHERE x.contype='p' AND x.conrelid=c.oid AND x.convalidated)
   AND EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
               WHERE i.indrelid=c.oid AND i.indisvalid AND i.indpred IS NULL
               AND a.attname=CASE c.relname WHEN 'mempool_snapshots' THEN 'snapshot_time' ELSE 'recorded_at' END)
   AND NOT EXISTS (SELECT 1 FROM pg_constraint x WHERE x.confrelid=c.oid)
   AND NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
 FROM pg_class c WHERE c.oid=to_regclass($1)`

// Preserve every tie at the newest non-future timestamp. A future-dated
// insertion cannot make the last trustworthy observation disappear.
const retainMempoolSQL = `
 SELECT id FROM ONLY mempool_snapshots
 WHERE snapshot_time < $1 AND snapshot_time > '-infinity'
   AND snapshot_time < (SELECT snapshot_time FROM ONLY mempool_snapshots
                        WHERE snapshot_time <= transaction_timestamp()
                        ORDER BY snapshot_time DESC LIMIT 1)
 ORDER BY snapshot_time, id LIMIT $2`

// Use the (algo, height DESC) index to seek the first 64 rows at or
// beyond each algorithm. Filter out any following algorithms after LIMIT.
// A direct equality probe can choose the height-only index and filter the
// entire history once per missing algorithm. The scalar lookup against
// the four-row keep set also lets the time scan stop at the batch limit.
// Retain everything at or after the newest non-future time in each set,
// the highest height and all current-parent rows.
const retainTemplatesSQL = `
 WITH keep AS MATERIALIZED (
    SELECT a.algo, max(t.height) AS high,
           max(t.recorded_at) FILTER (WHERE t.recorded_at <= transaction_timestamp()) AS witness
    FROM unnest(ARRAY['RXM','SHA3X','RXT','C29']) a(algo)
    CROSS JOIN LATERAL (
       SELECT algo, height, recorded_at FROM ONLY template_difficulty_snapshots
       WHERE algo >= a.algo ORDER BY algo, height DESC LIMIT 64
    ) t WHERE t.algo=a.algo GROUP BY a.algo
 )
 SELECT s.id FROM ONLY template_difficulty_snapshots s
 WHERE s.recorded_at < $1 AND s.recorded_at > '-infinity'
   AND s.height > 0 AND s.height <= $3 AND s.parent_hash <> $4
   AND (SELECT s.height<k.high AND s.recorded_at<k.witness FROM keep k WHERE k.algo=s.algo)
 ORDER BY s.recorded_at, s.id LIMIT $2`

// RetainObservations previews or applies a single bounded batch. The read-only
// preview and apply share the same selectors. Repeatable read aborts a delete
// of a sample refreshed since selection. Publication takes a conflicting lock
// on chain_state before replacing a branch.
func (d *DB) RetainObservations(ctx context.Context, request RetentionRequest) (RetentionResult, error) {
	request.Before = request.Before.UTC()
	if err := request.Validate(time.Now()); err != nil {
		return RetentionResult{}, err
	}
	result := RetentionResult{RetentionRequest: request}
	// Preview must be read-only even for an owner connection. Apply inherits
	// the session default, including a deliberate read-only operator setting.
	var mode pgx.TxAccessMode
	if !request.Apply {
		mode = pgx.ReadOnly
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	err := pgx.BeginTxFunc(ctx, d.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: mode}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='100ms';
          SET LOCAL statement_timeout='1s'; SET LOCAL transaction_timeout='2s'`); err != nil {
			return err
		}
		table := "mempool_snapshots"
		if request.Feed == RetentionTemplates {
			table = "template_difficulty_snapshots"
		}
		if request.Apply {
			// Both locks are acquired before the first snapshot. A busy
			// publisher or schema change wins instead of waiting behind us.
			if _, err := tx.Exec(ctx, "LOCK TABLE chain_state IN SHARE MODE NOWAIT"); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "LOCK TABLE ONLY "+table+" IN ROW EXCLUSIVE MODE NOWAIT"); err != nil {
				return err
			}
		}
		if err := checkSchema(ctx, tx); err != nil {
			return err
		}
		var safe bool
		if err := tx.QueryRow(ctx, retentionTargetSQL, table).Scan(&safe); err != nil {
			return err
		}
		if !safe {
			return errors.New("retention target needs a schema review")
		}
		var dbNow time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&dbNow); err != nil {
			return err
		}
		if err := request.Validate(dbNow); err != nil {
			return err
		}
		if skew := time.Since(dbNow); skew > time.Minute || skew < -time.Minute {
			return errors.New("retention clocks disagree")
		}
		st, err := readChain(ctx, tx)
		if err != nil {
			return err
		}
		if st.Quarantined {
			return errors.New("retention suspended during quarantine")
		}
		query := retainMempoolSQL
		args := []any{request.Before, request.Batch + 1}
		if request.Feed == RetentionTemplates {
			if !st.Initialized {
				return errors.New("retention requires a published template parent")
			}
			var matches bool
			if err := tx.QueryRow(ctx, "SELECT hash=$1 FROM blocks WHERE height=$2", st.Hash, st.Height).Scan(&matches); err != nil {
				return err
			}
			if !matches {
				return ErrStaleChain
			}
			query = retainTemplatesSQL
			args = append(args, st.Height, st.Hash)
		}
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		result.More = len(ids) > request.Batch
		if result.More {
			ids = ids[:request.Batch]
		}
		result.Selected = len(ids)
		if !request.Apply || len(ids) == 0 {
			return nil
		}
		tag, err := tx.Exec(ctx, "DELETE FROM ONLY "+table+" WHERE id=ANY($1::bigint[])", ids)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != int64(len(ids)) {
			return errors.New("retention affected an unexpected number of rows")
		}
		result.Deleted = len(ids)
		return nil
	})
	if err != nil {
		return RetentionResult{}, err
	}
	return result, nil
}
