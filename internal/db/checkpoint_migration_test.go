package db

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestExplicitCheckpointRejectsLegacyRefresh(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	installBefore(t, d, "0015")
	a := receiptBlock(0, 1, strings.Repeat("0", 64))
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{a}, nil, a.Block.Hash, "10"); err != nil {
		t.Fatal(err)
	}
	before, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.CheckSchema(ctx); err == nil {
		t.Fatal("accepted the legacy checkpoint default")
	}

	// Keep a real prepared statement alive across the migration. A stale
	// publisher would replace the outputs before incrementing the revision.
	old, err := d.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Release()
	const implicit = `INSERT INTO chain_state (start_height,tip_height,tip_hash,genesis_hash,revision)
 VALUES(0,0,$1,$1,1) ON CONFLICT(singleton) DO UPDATE SET revision=chain_state.revision+1`
	if _, err = old.Conn().Prepare(ctx, "old_publish", implicit); err != nil {
		t.Fatal(err)
	}
	tryOld := func(commit bool) error {
		tx, e := old.Begin(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback(ctx)
		if _, e = tx.Exec(ctx, "DELETE FROM outputs WHERE block_height=0"); e != nil {
			t.Fatal(e)
		}
		if _, e = tx.Exec(ctx, "old_publish", a.Block.Hash); e != nil {
			return e
		}
		if commit {
			return tx.Commit(ctx)
		}
		return nil
	}
	if err = tryOld(false); err != nil {
		t.Fatalf("legacy control: %v", err)
	}
	if err = d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	err = tryOld(true)
	var pgerr *pgconn.PgError
	if !errors.As(err, &pgerr) || pgerr.Code != "23502" || pgerr.TableName != "chain_state" || pgerr.ColumnName != "singleton" {
		t.Fatalf("expected mandatory checkpoint key, got %v", err)
	}
	after, err := d.AuditCoverage(ctx)
	if err != nil || after.Revision != before.Revision || after.Hash != before.Hash {
		t.Fatalf("old publisher changed checkpoint or children: %+v %v", after, err)
	}
	if _, err = d.FindPaymentByReference(ctx, a.Payments.Created[0].Reference); err != nil {
		t.Fatal(err)
	}
	if err = d.Publish(ctx, after, []IndexedBlock{a}, nil, a.Block.Hash, "10"); err != nil {
		t.Fatal(err)
	}
	after, err = d.AuditCoverage(ctx)
	if err != nil || after.Revision != before.Revision+1 {
		t.Fatalf("current publisher: %+v %v", after, err)
	}
	if err = d.Quarantine(ctx, after, "test"); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointDefaultRollbackAndDrift(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("migrations/0015_explicit_checkpoint.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.Pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if err = d.CheckSchema(ctx); err == nil {
		t.Fatal("accepted unsafe default with a current ledger")
	}
	if err = d.Migrate(ctx); err == nil {
		t.Fatal("silently accepted schema drift")
	}
	if err = pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
		if _, e := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE version='0015_explicit_checkpoint'`); e != nil {
			return e
		}
		_, e := tx.Exec(ctx, `INSERT INTO chain_state(quarantine_reason) VALUES ('legacy checkpoint')`)
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if err = d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := d.ChainState(ctx)
	if err != nil || !s.Quarantined || s.Reason != "legacy checkpoint" {
		t.Fatalf("lost quarantine during upgrade: %+v %v", s, err)
	}
}
