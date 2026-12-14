package repair

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each test owns a fresh schema. Never truncate a caller's existing tables.
func openDB(t *testing.T) *db.DB {
	t.Helper()
	ctx := t.Context()
	dsn := os.Getenv("TARI_EXPLORER_REWARDS_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set TARI_EXPLORER_REWARDS_TEST_POSTGRES_DSN to run Postgres repair tests")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{"repair_" + strings.ToLower(rand.Text())}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	d := &db.DB{Pool: pool}
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	label := "stale"
	var rows []db.IndexedBlock
	for h := uint64(1); h <= 2; h++ {
		b := target(h)
		extras := []string{"JagtechE0", "JagtechE0"}
		if h == 2 {
			extras[1] = "LuckyPool"
		}
		row := db.IndexedBlock{Block: db.Block{
			Height: h, Hash: b.Hash, PrevHash: target(h - 1).Hash, Timestamp: int64(b.Timestamp), PowAlgoRaw: b.Algo, PowAlgo: "SHA3X",
			Difficulty: b.Difficulty, OutputCount: 2, PoolTag: &label, RewardMicroMinotari: 1,
		}}
		for i, x := range extras {
			row.Outputs = append(row.Outputs, db.Output{Index: int32(i), OutputType: 1, CoinbaseExtra: []byte(x)})
		}
		rows = append(rows, row)
	}
	if err := d.Publish(ctx, db.ChainState{}, rows, nil, target(0).Hash, "ffff"); err != nil {
		t.Fatal(err)
	}
	return d
}

func state(t *testing.T, d *db.DB) db.ChainState {
	t.Helper()
	s, err := d.ChainState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func read(t *testing.T, d *db.DB, h uint64) db.Block {
	t.Helper()
	b, err := d.GetBlock(t.Context(), h)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAllFieldsDryRunCommitAndIdempotency(t *testing.T) {
	for _, field := range []Field{Reward, Adjusted, Achieved, PoolTag} {
		t.Run(string(field), func(t *testing.T) {
			d := openDB(t)
			ctx := t.Context()
			original := []db.Block{read(t, d, 1), read(t, d, 2)}
			rev := state(t, d).Revision
			peer := fixture{rows: []nodeclient.VerifiedBlock{sample(1), sample(2)}}
			peer.rows[1].Header.Reward = math.MaxUint64
			peer.rows[1].Difficulty.AdjustedDifficulty = value(math.MaxUint64)
			for round, want := range []int{2, 2, 0} {
				dry := round == 0
				// An incomplete first host must not contribute any rows to the retry.
				failed := fixture{rows: []nodeclient.VerifiedBlock{sample(1)}}
				scanned, changed, err := runBatch(ctx, d, state(t, d), []source{failed, peer}, field, 1, 2, dry)
				if err != nil || scanned != 2 || changed != want {
					t.Fatalf("round %d: scanned=%d changed=%d err=%v", round, scanned, changed, err)
				}
				if round == 1 {
					rev++
				}
				if got := state(t, d).Revision; got != rev {
					t.Fatalf("revision %d, want %d", got, rev)
				}
				for i, b := range original {
					if !dry {
						v := peer.rows[i]
						switch field {
						case Reward:
							b.RewardMicroMinotari = v.Header.Reward
						case Achieved:
							b.AchievedDifficulty = &v.Header.Difficulty
						case Adjusted:
							b.AdjustedDifficulty = v.Difficulty.AdjustedDifficulty
						case PoolTag:
							label := "JagtechE0"
							b.PoolTag = &label
							if i == 1 {
								b.PoolTag = nil
							}
						}
					}
					if got := read(t, d, b.Height); !reflect.DeepEqual(got, b) {
						t.Fatalf("round %d: got %+v, want %+v", round, got, b)
					}
				}
			}
		})
	}
}

func TestChangedBranchCannotReceiveOriginalMeasurements(t *testing.T) {
	for _, field := range []Field{Achieved, Adjusted, Reward} {
		t.Run(string(field), func(t *testing.T) {
			d := openDB(t)
			ctx := t.Context()
			s := state(t, d)
			replacement := read(t, d, 2)
			replacement.Hash = target(3).Hash
			replacement.AchievedDifficulty = value(111)
			replacement.OutputCount = 0
			peer := fixture{rows: []nodeclient.VerifiedBlock{sample(1), sample(2)}, duringRead: func() {
				if err := d.Publish(ctx, s, []db.IndexedBlock{{Block: replacement}}, value(2), s.GenesisHash, "ffff01"); err != nil {
					t.Fatal(err)
				}
			}}
			n, c, err := runBatch(ctx, d, s, []source{peer}, field, 1, 2, false)
			if !errors.Is(err, db.ErrStaleChain) || n != 0 || c != 0 {
				t.Fatalf("got %d/%d, %v", n, c, err)
			}
			if got := read(t, d, 2); !reflect.DeepEqual(got, replacement) {
				t.Fatalf("replacement overwritten: %+v", got)
			}
			if b := read(t, d, 1); b.RewardMicroMinotari != 1 || b.AdjustedDifficulty != nil || b.AchievedDifficulty != nil {
				t.Fatal("partial update before conflict")
			}
		})
	}
}

func TestIncompleteInputsCannotEraseStoredValues(t *testing.T) {
	d := openDB(t)
	ctx := t.Context()
	s := state(t, d)
	if _, err := d.Pool.Exec(ctx, "UPDATE blocks SET adjusted_difficulty=150,achieved_difficulty=250"); err != nil {
		t.Fatal(err)
	}
	b := read(t, d, 1)
	peer := fixture{rows: []nodeclient.VerifiedBlock{sample(1), sample(2)}}
	peer.rows[1].Difficulty.AdjustedDifficulty = nil
	peer.rows[1].Header.Reward = 0
	peer.rows[1].Header.Difficulty = 0
	if _, err := d.Pool.Exec(ctx, "DELETE FROM outputs WHERE block_height=2 AND output_index=1"); err != nil {
		t.Fatal(err)
	}
	for _, field := range []Field{Achieved, Adjusted, Reward, PoolTag} {
		n, c, err := runBatch(ctx, d, s, []source{peer}, field, 1, 2, false)
		if err == nil || n != 0 || c != 0 {
			t.Fatalf("%s: got %d/%d, %v", field, n, c, err)
		}
		if !reflect.DeepEqual(b, read(t, d, 1)) || state(t, d).Revision != s.Revision {
			t.Fatal("partial update")
		}
	}
	if tag := read(t, d, 2).PoolTag; tag == nil || *tag != "stale" {
		t.Fatal("missing output erased existing tag")
	}
	if _, err := d.Pool.Exec(ctx, "DELETE FROM blocks WHERE height=1"); err != nil {
		t.Fatal(err)
	}
	for _, field := range []Field{Achieved, Adjusted, Reward, PoolTag} {
		n, c, err := runBatch(ctx, d, s, []source{peer}, field, 1, 2, false)
		if err == nil || n != 0 || c != 0 {
			t.Fatalf("%s counted missing row: %d/%d, %v", field, n, c, err)
		}
	}
}

func TestDatabaseSnapshotGuards(t *testing.T) {
	d := openDB(t)
	ctx := t.Context()
	s := state(t, d)
	before, err := d.RepairTargets(ctx, 1, 2, true)
	if err != nil {
		t.Fatal(err)
	}
	after := append([]db.RepairTarget{}, before...)
	after[1].PoolTag = nil
	// Simulate an out-of-band change to a child without incrementing the checkpoint.
	if _, err := d.Pool.Exec(ctx, "UPDATE outputs SET coinbase_extra='changed' WHERE block_height=2 AND output_index=1"); err != nil {
		t.Fatal(err)
	}
	if c, err := d.ApplyRepairs(ctx, s, string(PoolTag), before, after, false); c != 0 || !errors.Is(err, db.ErrStaleChain) {
		t.Fatalf("stale inputs: %d, %v", c, err)
	}
	if err := d.Quarantine(ctx, s, "test"); err != nil {
		t.Fatal(err)
	}
	if n, c, err := RunBatch(ctx, d, nil, PoolTag, 1, 2, false); n != 0 || c != 0 || err == nil {
		t.Fatal("quarantine ignored")
	}
}

func TestBinaryAndSplitCoinbasesRemainReplayable(t *testing.T) {
	d := openDB(t)
	ctx := t.Context()
	// Valid raw extras may contain arbitrary bytes, including before a NUL.
	binary := []byte{'W', 'U', 'F', 255, 0, 42}
	if _, err := d.Pool.Exec(ctx, "UPDATE outputs SET coinbase_extra=$1 WHERE block_height=1", binary); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `DELETE FROM outputs WHERE block_height=2;
 INSERT INTO outputs(block_height,output_index,output_type,coinbase_extra)
 VALUES(2,1,1,'LuckyPool'),(2,0,1,'JagtechE0')`); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{2, 0} {
		if n, c, err := RunBatch(ctx, d, nil, PoolTag, 1, 2, false); n != 2 || c != want || err != nil {
			t.Fatalf("%d/%d, %v", n, c, err)
		}
	}
	for h := uint64(1); h <= 2; h++ {
		b, err := d.BlockDetail(ctx, h)
		if err != nil {
			t.Fatal(err)
		}
		if b.Block.PoolTag != nil {
			t.Fatalf("height %d: ambiguous tag %q", h, *b.Block.PoolTag)
		}
		if h == 1 && !reflect.DeepEqual(b.Outputs[0].CoinbaseExtra, binary) {
			t.Fatal("raw bytes changed")
		}
	}
}

func TestMismatchedStoredHashAndWriteCount(t *testing.T) {
	d := openDB(t)
	ctx := t.Context()
	s := state(t, d)
	before, err := d.RepairTargets(ctx, 1, 2, false)
	if err != nil {
		t.Fatal(err)
	}
	after := append([]db.RepairTarget{}, before...)
	for i := range after {
		after[i].Reward = 42
	}
	// Even a direct row replacement that bypasses the checkpoint is detected.
	if _, err := d.Pool.Exec(ctx, "UPDATE blocks SET hash=$1 WHERE height=2", target(3).Hash); err != nil {
		t.Fatal(err)
	}
	if c, err := d.ApplyRepairs(ctx, s, string(Reward), before, after, false); c != 0 || !errors.Is(err, db.ErrStaleChain) {
		t.Fatalf("stale hash: %d, %v", c, err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE blocks SET hash=$1 WHERE height=2", target(2).Hash); err != nil {
		t.Fatal(err)
	}
	// Simulate the database suppressing an UPDATE after the initial checks.
	if _, err := d.Pool.Exec(ctx, `CREATE FUNCTION skip_repair() RETURNS trigger LANGUAGE plpgsql AS
 $$ BEGIN RETURN NULL; END $$;
 CREATE TRIGGER skip_second BEFORE UPDATE ON blocks FOR EACH ROW WHEN (OLD.height=2) EXECUTE FUNCTION skip_repair()`); err != nil {
		t.Fatal(err)
	}
	if c, err := d.ApplyRepairs(ctx, s, string(Reward), before, after, false); c != 0 || !errors.Is(err, db.ErrStaleChain) {
		t.Fatalf("suppressed write: %d, %v", c, err)
	}
	if read(t, d, 1).RewardMicroMinotari != 1 || state(t, d).Revision != s.Revision {
		t.Fatal("failed update committed a partial batch")
	}
}

// A preview is used on snapshots and read-only replicas. It must validate the
// same evidence without blocking the publisher or asking for row write locks.
func TestPreviewOnReadOnlyDatabase(t *testing.T) {
	d := openDB(t)
	ctx := t.Context()
	cfg := d.Pool.Config()
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "150ms"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ro := &db.DB{Pool: pool}
	original := state(t, d)
	before, err := ro.RepairTargets(ctx, 1, 2, true)
	if err != nil {
		t.Fatal(err)
	}
	peer := fixture{rows: []nodeclient.VerifiedBlock{sample(1), sample(2)}}
	// Model a writer holding the publication lock. A snapshot reader can
	// still compare all the previously committed rows.
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "LOCK TABLE chain_state IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	for _, field := range []Field{Reward, Adjusted, Achieved, PoolTag} {
		scanned, n, err := runBatch(ctx, ro, original, []source{peer}, field, 1, 2, true)
		if err != nil || scanned != 2 || n != 2 {
			t.Errorf("%s preview scanned=%d changed=%d err=%v", field, scanned, n, err)
		}
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runBatch(ctx, ro, original, []source{peer}, PoolTag, 1, 2, false); err == nil {
		t.Fatal("read-only connection applied a repair")
	}
	after, err := d.RepairTargets(ctx, 1, 2, true)
	if err != nil || !reflect.DeepEqual(after, before) || !original.SameCheckpoint(state(t, d)) {
		t.Fatal("preview changed database")
	}
	stale := original
	stale.Revision++
	if _, err := ro.ApplyRepairs(ctx, stale, string(PoolTag), before, before, true); !errors.Is(err, db.ErrStaleChain) {
		t.Fatalf("stale preview: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE blocks SET pool_tag='changed' WHERE height=2"); err != nil {
		t.Fatal(err)
	}
	if _, err := ro.ApplyRepairs(ctx, original, string(PoolTag), before, before, true); !errors.Is(err, db.ErrStaleChain) {
		t.Fatalf("changed rows: %v", err)
	}
}
