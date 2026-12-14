package db

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func isolatedSchema(t *testing.T, base *DB) *DB {
	t.Helper()
	cfg := base.Pool.Config()
	name := fmt.Sprintf("test_%d", time.Now().UnixNano())
	ctx := context.Background()
	if _, err := base.Pool.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := base.Pool.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	cfg.MaxConns = 5
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &DB{Pool: pool}
}

func installBefore(t *testing.T, d *DB, before string) {
	t.Helper()
	ctx := t.Context()
	if _, err := d.Pool.Exec(ctx, "CREATE TABLE schema_migrations(version text primary key, applied_at timestamptz not null default now())"); err != nil {
		t.Fatal(err)
	}
	entries, err := fs.Glob(migrationFS, "migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range entries {
		if f >= "migrations/"+before {
			break
		}
		q, err := migrationFS.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Pool.Exec(ctx, string(q)); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Pool.Exec(ctx, "INSERT INTO schema_migrations(version) VALUES($1)", strings.TrimSuffix(strings.TrimPrefix(f, "migrations/"), ".up.sql")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConcurrentMigrations(t *testing.T) {
	ctx := context.Background()
	base := openTestDB(t)
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy_%t", legacy), func(t *testing.T) {
			d := isolatedSchema(t, base)
			if legacy {
				// Install the actual previous release, including its two distinct 0003 names.
				installBefore(t, d, "0012")
				if _, err := d.Pool.Exec(ctx, `INSERT INTO blocks(height,hash,prev_hash,"timestamp",pow_algo) VALUES (42,'legacy','',0,'RXM')`); err != nil {
					t.Fatal(err)
				}
			}
			start := make(chan struct{})
			results := make(chan error, 5)
			for range 5 {
				go func() { <-start; results <- d.Migrate(ctx) }()
			}
			close(start)
			for range 5 {
				if err := <-results; err != nil {
					t.Error(err)
				}
			}
			want := migrationVersions(t)
			var got []string
			if err := d.Pool.QueryRow(ctx, `SELECT array_agg(version ORDER BY version COLLATE "C") FROM schema_migrations`).Scan(&got); err != nil || !slices.Equal(got, want) {
				t.Fatalf("migration ledger %q, want %q: %v", got, want, err)
			}
			s, err := d.ChainState(ctx)
			if err != nil || s.Quarantined != legacy || s.Initialized {
				t.Fatalf("state %+v: %v", s, err)
			}
			if legacy {
				if _, err := d.GetBlock(ctx, 42); err != nil {
					t.Fatal(err)
				}
				if err := d.Publish(ctx, s, []IndexedBlock{fixture(42, "x", "p")}, nil, "genesis", "01"); err == nil {
					t.Fatal("certified legacy rows")
				}
			}
			if _, err := d.Pool.Exec(ctx, "DROP INDEX idx_blocks_algo_latest"); err != nil {
				t.Fatal(err)
			}
			if err := d.CheckSchema(ctx); err == nil {
				t.Fatal("missing index was accepted")
			}
			if _, err := d.Pool.Exec(ctx, "ALTER TABLE outputs DROP COLUMN commitment"); err != nil {
				t.Fatal(err)
			}
			if err := d.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "outputs.commitment") {
				t.Fatalf("undetected drift: %v", err)
			}
		})
	}
}

func TestInterruptedMigrationRollsBack(t *testing.T) {
	ctx := context.Background()
	d := isolatedSchema(t, openTestDB(t))
	if _, err := d.Pool.Exec(ctx, "CREATE TABLE idx_blocks_algo_latest (id integer)"); err != nil {
		t.Fatal(err)
	}
	if err := d.Migrate(ctx); err == nil {
		t.Fatal("expected DDL failure")
	}
	var clean bool
	if err := d.Pool.QueryRow(ctx, `SELECT to_regclass('chain_state') IS NULL AND NOT EXISTS(SELECT FROM schema_migrations WHERE version='0012_chain_state')`).Scan(&clean); err != nil || !clean {
		t.Fatalf("partial migration: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, "DROP TABLE idx_blocks_algo_latest"); err != nil {
		t.Fatal(err)
	}
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
}

func fixture(height uint64, hash, parent string) IndexedBlock {
	wide := uint64(math.MaxUint64)
	return IndexedBlock{
		Block:   Block{Height: height, Hash: hash, PrevHash: parent, PowAlgo: "RXM", Nonce: wide, KernelCount: 1, OutputCount: 1, Difficulty: wide, RewardMicroMinotari: wide, AdjustedDifficulty: &wide, AchievedDifficulty: &wide},
		Kernels: []Kernel{{Hash: []byte(hash)}}, Outputs: []Output{{Commitment: []byte(hash), Maturity: wide}},
	}
}

func TestPublicationSnapshot(t *testing.T) {
	ctx := context.Background()
	d := openTestDB(t)
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{fixture(10, "a", "p"), fixture(11, "b", "a")}, nil, "g", "10"); err != nil {
		t.Fatal(err)
	}
	st, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fork := uint64(11)
	if _, err := d.Pool.Exec(ctx, "ALTER TABLE outputs ADD CONSTRAINT simulate_failure CHECK (block_height<>11) NOT VALID"); err != nil {
		t.Fatal(err)
	}
	err = d.Publish(ctx, st, []IndexedBlock{fixture(11, "c", "a")}, &fork, "g", "11")
	if _, dropErr := d.Pool.Exec(ctx, "ALTER TABLE outputs DROP CONSTRAINT simulate_failure"); dropErr != nil {
		t.Fatal(dropErr)
	}
	if err == nil || !strings.Contains(err.Error(), "simulate_failure") {
		t.Fatalf("failed to inject output error: %v", err)
	}
	// Force a commit between a reader's first and subsequent queries. The
	// inner writer uses a separate connection and must not wait on this reader.
	if err := d.ReadSnapshot(ctx, func(view context.Context) error {
		before, err := d.ChainState(view)
		if err != nil {
			return err
		}
		if before.Revision != st.Revision || before.Hash != "b" {
			return fmt.Errorf("checkpoint changed on failure: %+v", before)
		}
		if err := d.Publish(ctx, st, []IndexedBlock{fixture(11, "c", "a")}, &fork, "g", "11"); err != nil {
			return err
		}
		detail, err := d.BlockDetail(view, 11)
		if err != nil {
			return err
		}
		if detail.Block.Hash != "b" || string(detail.Kernels[0].Hash) != "b" || string(detail.Outputs[0].Commitment) != "b" || detail.Outputs[0].Maturity != math.MaxUint64 || detail.Block.Difficulty != math.MaxUint64 {
			return fmt.Errorf("inconsistent snapshot: %+v", detail)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.Publish(ctx, st, nil, nil, "g", "10"); !errors.Is(err, ErrStaleChain) {
		t.Fatalf("accepted stale writer: %v", err)
	}
	if _, err := d.FindOutputByCommitment(ctx, []byte("b")); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("orphan search hit", err)
	}
	current, err := d.BlockDetail(ctx, 11)
	if err != nil || current.Block.Hash != "c" || string(current.Outputs[0].Commitment) != "c" {
		t.Fatalf("missing replacement: %+v: %v", current, err)
	}
}

func TestAuditCoverage(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	a, b, c := fixture(10, "a", "p"), fixture(11, "b", "a"), fixture(12, "c", "b")
	for _, v := range []IndexedBlock{a, b, c} {
		v.Outputs[0].OutputType = 1
	}
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{a, b, c}, nil, "g", "01"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.AuditCoverage(ctx); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"DELETE FROM kernels WHERE block_height=11",
		"UPDATE blocks SET prev_hash='orphan' WHERE height=12",
		"UPDATE outputs SET output_index=3 WHERE block_height=10",
		"UPDATE blocks SET achieved_difficulty=1 WHERE height=11",
		"DELETE FROM blocks WHERE height=11",
	} {
		tx, err := d.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
		_, err = d.AuditCoverage(context.WithValue(ctx, snapshotKey{d}, tx))
		if e := tx.Rollback(ctx); e != nil {
			t.Fatal(e)
		}
		if err == nil {
			t.Fatalf("audit missed %q", query)
		}
	}
}

func TestSnapshotWriterRejectsOldBranch(t *testing.T) {
	ctx := context.Background()
	d := openTestDB(t)
	a := fixture(10, "a", "p")
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{a}, nil, "g", "01"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.UpsertDifficultySnapshot(ctx, DifficultySnapshot{Algo: "RXM", Height: 10, Difficulty: 32, RecordedAt: time.Now()}); !errors.Is(err, ErrStaleChain) {
		t.Fatalf("stale target accepted: %v", err)
	}
	if _, err := d.UpsertTemplateDifficultySnapshot(ctx, TemplateDifficultySnapshot{Algo: "RXM", Height: 11, ParentHash: "old", RecordedAt: time.Now()}); !errors.Is(err, ErrStaleChain) {
		t.Fatalf("stale template accepted: %v", err)
	}
	if err := d.UpsertBlock(ctx, a.Block); !errors.Is(err, ErrStaleChain) {
		t.Fatal("unguarded write allowed", err)
	}
}

// A recent window borrows one predecessor outside the range, rejects a
// mismatching hash and a gap even if the last seen hash happens to match.
func TestBoundedTimeWindowAndMissingAlgorithm(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	for _, b := range []Block{
		{Height: 8, Hash: "a", Timestamp: 100, PowAlgo: "RXM"},
		{Height: 9, Hash: "b", PrevHash: "a", Timestamp: 120, PowAlgo: "RXM"},
		{Height: 10, Hash: "c", PrevHash: "wrong", Timestamp: 151, PowAlgo: "SHA3X"},
		{Height: 12, Hash: "d", PrevHash: "c", Timestamp: 211, PowAlgo: "SHA3X"},
		{Height: 13, Hash: "e", PrevHash: "d", Timestamp: 205, PowAlgo: "SHA3X"},
	} {
		if err := d.UpsertBlock(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := d.BlockTimeDeltaBuckets(ctx, 1, 9, 13)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 || rows[0].SampleCount != 1 || rows[0].MedianSeconds == nil || *rows[0].MedianSeconds != 20 || rows[1].SampleCount != 0 || rows[1].MedianSeconds != nil || rows[2].SampleCount != 0 || rows[3].SampleCount != 1 || rows[3].MedianSeconds == nil || *rows[3].MedianSeconds != -6 {
		t.Fatalf("wrong predecessor or time delta: %+v", rows)
	}
	summary, err := d.BlockTimeSummary(ctx, 9, 13)
	if err != nil || summary.SampleCount != 2 || summary.Median == nil || *summary.Median != 7 {
		t.Fatalf("summary %+v: %v", summary, err)
	}
	current, err := d.CurrentDifficultyPerAlgo(ctx)
	if err != nil || len(current) != 2 || current[0].Algo != "RXM" || current[0].Height != 9 || current[1].Algo != "SHA3X" || current[1].Height != 13 {
		t.Fatalf("latest %+v: %v", current, err)
	}
}

func TestShorterReplacementRequiresWorkingCascade(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	original := []IndexedBlock{fixture(10, "a", "p"), fixture(11, "b", "a"), fixture(12, "c", "b")}
	if err := d.Publish(ctx, ChainState{}, original, nil, "g", "10"); err != nil {
		t.Fatal(err)
	}
	before, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate drift after startup without needing superuser privileges.
	if _, err := d.Pool.Exec(ctx, "ALTER TABLE outputs DROP CONSTRAINT outputs_block_height_fkey"); err != nil {
		t.Fatal(err)
	}
	from := uint64(11)
	err = d.Publish(ctx, before, []IndexedBlock{fixture(11, "x", "a")}, &from, "g", "11")
	if err == nil || !strings.Contains(err.Error(), "unsafe suffix replacement") {
		t.Fatalf("wanted failed publication guard, got %v", err)
	}
	after, err := d.ChainState(ctx)
	if err != nil || after.Height != before.Height || after.Hash != before.Hash || after.Revision != before.Revision {
		t.Fatalf("moved checkpoint %+v, %v", after, err)
	}
	var intact bool
	if err := d.Pool.QueryRow(ctx, `SELECT count(*)=2 FROM blocks b JOIN outputs o ON o.block_height=b.height WHERE b.hash IN ('b','c')`).Scan(&intact); err != nil || !intact {
		t.Fatalf("lost original branch: %v", err)
	}
}

func TestLargeTimeDeltasKeepSamplePrecision(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	for i, ts := range []int64{1000, 1000, 51000} {
		b := Block{Height: uint64(i), Hash: fmt.Sprint(i + 1), PrevHash: fmt.Sprint(i), Timestamp: ts, PowAlgo: "RXM"}
		if err := d.UpsertBlock(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := d.BlockTimeDeltaBuckets(ctx, 3, 0, 2)
	if err != nil || len(rows) != 1 || rows[0].SampleCount != 2 {
		t.Fatalf("bucket rows %+v: %v", rows, err)
	}
	summary, err := d.BlockTimeSummary(ctx, 0, 2)
	if err != nil || summary.SampleCount != 2 {
		t.Fatalf("summary %+v: %v", summary, err)
	}
	// Sample deviation for 0 and 50,000 seconds. PostgreSQL's unscaled
	// bigint aggregate rounds large deviations before float conversion.
	want := math.Sqrt(1_250_000_000)
	for name, got := range map[string]*float64{"bucket": rows[0].StdDevSeconds, "summary": summary.StdDev} {
		if got == nil {
			t.Fatalf("%s missing deviation", name)
		}
		if math.Abs(*got-want) > math.Nextafter(want, math.Inf(1))-want {
			t.Errorf("%s deviation %.17g, want %.17g", name, *got, want)
		}
	}
}
