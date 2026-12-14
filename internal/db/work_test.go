package db

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestWorkComparison(t *testing.T) {
	a := WorkAnchor{Height: 4, Hash: "a", Work: "000100"}
	for _, v := range []struct {
		next     WorkAnchor
		want     int
		conflict bool
	}{
		{WorkAnchor{4, "a", "0100"}, 0, false},
		{WorkAnchor{5, "b", "ff"}, -1, false},
		{WorkAnchor{3, "b", "0101"}, 1, false},
		{WorkAnchor{4, "b", "000100"}, 0, true},
		{WorkAnchor{4, "a", "ff"}, 0, true},
		{WorkAnchor{4, "a", "0101"}, 0, true},
		{WorkAnchor{7, "a", "0100"}, 0, true},
	} {
		cmp, err := v.next.Compare(a)
		if cmp != v.want || (err != nil) != v.conflict || v.conflict && !errors.Is(err, ErrConflictingWork) {
			t.Fatalf("compare %+v: %d %v", v.next, cmp, err)
		}
	}
	for _, work := range []string{"", "-1", "0", "010", "+1", "00", "000000", strings.Repeat("ff", 65), "xy"} {
		b := a
		b.Work = work
		if _, err := a.Compare(b); err == nil {
			t.Fatalf("accepted malformed work %q", work)
		}
	}
	g := WorkAnchor{Height: 0, Hash: "g", Work: "00"}
	if cmp, err := g.Compare(g); cmp != 0 || err != nil {
		t.Fatalf("zero genesis: %d %v", cmp, err)
	}
}

func TestPendingCheckpointMigration(t *testing.T) {
	ctx := t.Context()
	base := openTestDB(t)
	for _, verified := range []bool{false, true} {
		name := "incomplete"
		if verified {
			name = "verified"
		}
		t.Run(name, func(t *testing.T) {
			d := isolatedSchema(t, base)
			installBefore(t, d, "0013")
			if _, err := d.Pool.Exec(ctx, `INSERT INTO blocks(height,hash,prev_hash,"timestamp",pow_algo) VALUES (7,'a','',0,'RXM')`); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Pool.Exec(ctx, `INSERT INTO chain_state (genesis_hash,start_height,tip_height,tip_hash,revision,accumulated_work,verified_at)
   VALUES ('g',7,7,'a',100,CASE WHEN $1 THEN '10' ELSE '' END,CASE WHEN $1 THEN to_timestamp(1700000000) END)`, verified); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := d.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
			}
			s, err := d.ChainState(ctx)
			if err != nil || !s.Initialized || s.Quarantined || s.Pending != (WorkAnchor{}) || s.Height != 7 || s.Start != 7 || s.Hash != "a" || s.GenesisHash != "g" || s.Revision != 100 ||
				verified != (s.Work == "10") || verified != (s.VerifiedAt != nil) || verified && s.VerifiedAt.Unix() != 1700000000 || !verified && s.Work != "" {
				t.Fatalf("legacy checkpoint after 0013 %+v %v", s, err)
			}
			downgrade, err := os.ReadFile("migrations/0013_pending_tip.down.sql")
			if err != nil {
				t.Fatal(err)
			}
			down := func() error {
				return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
					if _, err := tx.Exec(ctx, string(downgrade)); err != nil {
						return err
					}
					_, err := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE version='0013_pending_tip'`)
					return err
				})
			}
			head := WorkAnchor{9, strings.Repeat("ab", 32), "12"}
			if err := d.PublishPending(ctx, s, []IndexedBlock{fixture(8, "b", "a")}, nil, "g", head); err != nil {
				t.Fatal(err)
			}
			if err := down(); err == nil || !strings.Contains(err.Error(), "finish catch-up") {
				t.Fatalf("unsafe rollback accepted or wrong error: %v", err)
			}
			mid, err := d.ChainState(ctx)
			if err != nil || mid.Pending != head || mid.Work != "" || mid.VerifiedAt != nil || mid.Height != 8 || mid.Revision != 101 {
				t.Fatalf("lost pending checkpoint %+v %v", mid, err)
			}
			if err := d.Publish(ctx, mid, []IndexedBlock{fixture(9, head.Hash, "b")}, nil, "g", head.Work); err != nil {
				t.Fatal(err)
			}
			before, err := d.ChainState(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := down(); err != nil {
				t.Fatal(err)
			}
			var removed bool
			if err := d.Pool.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM pg_attribute WHERE attrelid='chain_state'::regclass AND attname LIKE 'pending_%' AND NOT attisdropped)
     AND NOT EXISTS(SELECT FROM schema_migrations WHERE version='0013_pending_tip')`).Scan(&removed); err != nil || !removed {
				t.Fatalf("down migration incomplete %v", err)
			}
			if err := d.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			after, err := d.ChainState(ctx)
			if err != nil || !before.SameCheckpoint(after) || after.Pending != (WorkAnchor{}) || after.Work != "12" || after.VerifiedAt == nil {
				t.Fatalf("round-trip changed verified head %+v %v", after, err)
			}
		})
	}
}

func TestPublishEnforcesAnchor(t *testing.T) {
	d := isolatedSchema(t, openTestDB(t))
	ctx := t.Context()
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	a := WorkAnchor{10, strings.Repeat("ab", 32), "0410"}
	prefix := []IndexedBlock{fixture(4, "a", "p"), fixture(5, "b", "a")}
	for i := range prefix {
		prefix[i].Outputs[0].OutputType = 1
	}
	if err := d.PublishPending(ctx, ChainState{}, prefix, nil, "g", a); err != nil {
		t.Fatal(err)
	}
	s, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	from := uint64(5)
	for _, attempt := range []func() error{
		func() error { return d.Publish(ctx, s, []IndexedBlock{fixture(6, "c", "b")}, nil, "g", "0410") },
		func() error { return d.Publish(ctx, s, []IndexedBlock{fixture(6, "c", "b")}, nil, "g", "040f") },
		func() error { return d.PublishPending(ctx, s, []IndexedBlock{fixture(5, "fork", "a")}, &from, "g", a) },
		func() error {
			return d.PublishPending(ctx, s, []IndexedBlock{fixture(6, "c", "b")}, nil, "g", WorkAnchor{11, a.Hash, "0411"})
		},
	} {
		if err := attempt(); err == nil {
			t.Fatal("accepted contradictory work")
		}
		if now, err := d.AuditCoverage(ctx); err != nil || !s.SameCheckpoint(now) {
			t.Fatalf("rollback %+v: %v", now, err)
		}
	}
	// A broken restore can retain the columns but lose the check constraint.
	if _, err := d.Pool.Exec(ctx, `ALTER TABLE chain_state DROP CONSTRAINT chain_state_pending_tip; UPDATE chain_state SET pending_work=''`); err != nil {
		t.Fatal(err)
	}
	if err := d.CheckSchema(ctx); err == nil {
		t.Fatal("accepted a missing pending-head constraint")
	}
	if _, err := d.ChainState(ctx); err == nil {
		t.Fatal("accepted a hash without a score")
	}
}
