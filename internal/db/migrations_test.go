package db

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func migrationVersions(t *testing.T) []string {
	t.Helper()
	names, err := fs.Glob(migrationFS, "migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	for i, f := range names {
		names[i] = strings.TrimSuffix(strings.TrimPrefix(f, "migrations/"), ".up.sql")
	}
	return names
}

// Exercise manual rollback in reverse order on a fully migrated test schema.
// A refusal must preserve every newer safeguard and matching ledger entry.
func rollbackThrough(t *testing.T, d *DB, target string) error {
	t.Helper()
	ctx := t.Context()
	versions := migrationVersions(t)
	start := slices.Index(versions, target)
	if start < 0 {
		t.Fatalf("unknown rollback target %q", target)
	}
	return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		for _, version := range slices.Backward(versions[start:]) {
			down, err := os.ReadFile("migrations/" + version + ".down.sql")
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, string(down)); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE version=$1", version)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("missing ledger entry for %s", version)
			}
		}
		return nil
	})
}

func TestMigrationInventory(t *testing.T) {
	up := migrationVersions(t)
	// Compare the actual directory with what the binary embeds. A single
	// .sql file without an up/down suffix would otherwise be silently ignored.
	files, err := fs.Glob(os.DirFS("."), "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	var pairs []string
	for _, v := range up {
		pairs = append(pairs, "migrations/"+v+".down.sql", "migrations/"+v+".up.sql")
	}
	if !slices.Equal(files, pairs) {
		t.Fatalf("unpaired migrations: have %q, want %q", files, pairs)
	}

	// Both 0003 names are already in deployed ledgers. Never renumber them.
	if len(up) < 4 || !slices.Contains(up, "0014_payment_index") ||
		!slices.Contains(up, "0015_explicit_checkpoint") || up[2] != "0003_analysis_indexes" || up[3] != "0003_kernels_outputs" {
		t.Fatalf("missing migration or renamed 0003: %q", up)
	}
	valid := regexp.MustCompile(`^[0-9]{4}_[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
	for i, name := range up {
		want := i + 1
		if i >= 3 {
			want--
		}
		if !valid.MatchString(name) || !strings.HasPrefix(name, fmt.Sprintf("%04d_", want)) {
			t.Errorf("expected migration %04d, got %q", want, name)
		}
	}
}

func TestPaymentMigrationLockTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	d := isolatedSchema(t, openTestDB(t))
	installBefore(t, d, "0014")

	// Hold an ordinary reader open on the second table. The preceding blocks
	// change and index build must roll back with the failed ALTER on outputs.
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT 1 FROM outputs LIMIT 1"); err != nil {
		t.Fatal(err)
	}
	cfg := d.Pool.Config()
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "250ms"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	err = (&DB{Pool: pool}).Migrate(ctx)
	var pgerr *pgconn.PgError
	if !errors.As(err, &pgerr) || pgerr.Code != "55P03" || !strings.Contains(err.Error(), "0014_payment_index") {
		t.Fatalf("expected lock timeout during 0014, got %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var clean bool
	err = d.Pool.QueryRow(ctx, `SELECT to_regclass('blocks_payment_gaps') IS NULL
 AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='blocks'::regclass AND attname='payment_input_count')
 AND NOT EXISTS (SELECT FROM schema_migrations WHERE version='0014_payment_index')`).Scan(&clean)
	if err != nil || !clean {
		t.Fatalf("partial payment migration: clean=%t err=%v", clean, err)
	}

	// Retry from a separate session while the first pool is still open. A
	// leaked session advisory lock would prevent this writer from proceeding.
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
}
