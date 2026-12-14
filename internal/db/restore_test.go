package db

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestRestoreKeyDrift(t *testing.T) {
	d := isolatedSchema(t, openTestDB(t))
	ctx := t.Context()
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `ALTER TABLE kernels RENAME CONSTRAINT kernels_block_height_fkey TO renamed_fk`); err != nil {
		t.Fatal(err)
	}
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatalf("equivalent constraints with different names: %v", err)
	}
	for _, tc := range []struct{ name, change string }{
		{"output child", `ALTER TABLE outputs DROP CONSTRAINT outputs_block_height_fkey;
		 ALTER TABLE outputs ADD FOREIGN KEY (output_index) REFERENCES blocks(height) ON DELETE CASCADE`},
		{"kernel parent", `ALTER TABLE blocks ADD UNIQUE (timestamp);
		 ALTER TABLE kernels DROP CONSTRAINT renamed_fk;
		 ALTER TABLE kernels ADD FOREIGN KEY (block_height) REFERENCES blocks(timestamp) ON DELETE CASCADE`},
		{"legacy child", `ALTER TABLE block_kernels DROP CONSTRAINT block_kernels_block_height_fkey;
		 ALTER TABLE block_kernels ADD FOREIGN KEY (total_fee) REFERENCES blocks(height) ON DELETE CASCADE`},
		{"checkpoint", `ALTER TABLE chain_state DROP CONSTRAINT chain_state_tip_height_fkey;
		 ALTER TABLE chain_state ADD FOREIGN KEY (start_height) REFERENCES blocks(height) DEFERRABLE INITIALLY DEFERRED`},
		{"checkpoint delete", `ALTER TABLE chain_state DROP CONSTRAINT chain_state_tip_height_fkey;
		 ALTER TABLE chain_state ADD FOREIGN KEY (tip_height) REFERENCES blocks(height) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED`},
		{"checkpoint key", `ALTER TABLE chain_state DROP CONSTRAINT chain_state_pkey;
		 ALTER TABLE chain_state ADD PRIMARY KEY (revision)`},
		{"output key", `ALTER TABLE outputs DROP CONSTRAINT outputs_pkey;
		 ALTER TABLE outputs ADD PRIMARY KEY (output_index,block_height)`},
		{"kernel key", `ALTER TABLE kernels DROP CONSTRAINT kernels_pkey;
		 ALTER TABLE kernels ADD PRIMARY KEY (block_height,fee)`},
		{"unenforced", `ALTER TABLE outputs ALTER CONSTRAINT outputs_block_height_fkey NOT ENFORCED`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := d.Pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err := tx.Exec(ctx, tc.change); err != nil {
				t.Fatal(err)
			}
			if err := checkSchema(ctx, tx); err == nil || !strings.Contains(err.Error(), "publication constraint") {
				t.Fatalf("unexpected check result for drifted key: %v", err)
			}
		})
	}
}

func TestRestoredOrphanBounds(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	a := fixture(10, "a", "p")
	a.Outputs[0].OutputType = 1
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{a}, nil, "g", "01"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.AuditCoverage(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ReconciliationCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	// A deferred foreign key exposes orphaned rows to a single snapshot
	// without needing special privileges or committing invalid data.
	for _, tc := range []struct{ table, insert string }{
		{"outputs", "INSERT INTO outputs(block_height,output_index) VALUES ($1,0)"},
		{"kernels", "INSERT INTO kernels(block_height,kernel_index) VALUES ($1,0)"},
		{"block_kernels", "INSERT INTO block_kernels(block_height) VALUES ($1)"},
		{"output_spends", "INSERT INTO output_spends(block_height,input_index,output_hash) VALUES ($1,0,decode(repeat('a0',32),'hex'))"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			if _, err := d.Pool.Exec(ctx, "ALTER TABLE "+tc.table+" ALTER CONSTRAINT "+tc.table+"_block_height_fkey DEFERRABLE INITIALLY DEFERRED"); err != nil {
				t.Fatal(err)
			}
			if err := d.CheckSchema(ctx); err != nil {
				t.Fatal(err)
			}
			for _, h := range []int64{9, 90} {
				tx, err := d.Pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, tc.insert, h); err != nil {
					_ = tx.Rollback(ctx)
					t.Fatal(err)
				}
				view := context.WithValue(ctx, snapshotKey{d}, tx)
				_, auditErr := d.AuditCoverage(view)
				_, reconcileErr := d.ReconciliationCheckpoint(view)
				if err := tx.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
				if auditErr == nil || !strings.Contains(auditErr.Error(), "child rows") ||
					reconcileErr == nil || !strings.Contains(reconcileErr.Error(), "checkpoint boundaries") {
					t.Fatalf("orphan %d: audit %v, reconciliation %v", h, auditErr, reconcileErr)
				}
			}
		})
	}
}

func TestRestoreIndexSemantics(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, change string
		ok           bool
	}{
		{"renamed", "ALTER INDEX idx_outputs_commitment RENAME TO equivalent", true},
		{"merged equality lookups", `DROP INDEX idx_kernels_excess_sig_signature, idx_kernels_excess_sig_full;
       CREATE INDEX equivalent ON kernels(excess_sig_signature,excess_sig_nonce)`, true},
		{"reverse scan with include", `DROP INDEX idx_blocks_algo_latest;
       CREATE INDEX equivalent ON blocks(pow_algo DESC,height ASC) INCLUDE (hash)`, true},
		{"equivalent unique index", `ALTER TABLE template_difficulty_snapshots DROP CONSTRAINT template_difficulty_snapshots_algo_height_key;
       CREATE UNIQUE INDEX equivalent ON template_difficulty_snapshots(height,algo) INCLUDE (reward)`, true},
		{"wrong relation", `DROP INDEX idx_template_parent;
       CREATE INDEX idx_template_parent ON blocks(prev_hash,height)`, false},
		{"wrong leading column", `DROP INDEX idx_mempool_snapshots_snapshot_time;
       CREATE INDEX idx_mempool_snapshots_snapshot_time ON mempool_snapshots(unconfirmed_txs,snapshot_time)`, false},
		{"wrong order", `DROP INDEX idx_blocks_algo_latest;
       CREATE INDEX idx_blocks_algo_latest ON blocks(pow_algo,height)`, false},
		{"wrong method", `DROP INDEX idx_outputs_commitment;
       CREATE INDEX idx_outputs_commitment ON outputs USING hash(commitment)`, false},
		{"partial", `DROP INDEX idx_template_height;
       CREATE INDEX idx_template_height ON template_difficulty_snapshots(height) WHERE height<1000`, false},
		{"included non-key", `DROP INDEX idx_kernels_excess_sig_full;
       CREATE INDEX idx_kernels_excess_sig_full ON kernels(excess_sig_nonce) INCLUDE (excess_sig_signature)`, false},
		{"template retention seek", `DROP INDEX idx_template_difficulty_snapshots_algo_height`, false},
		{"template age seek", `DROP INDEX idx_template_difficulty_snapshots_recorded_at`, false},
		{"missing template arbiter", `ALTER TABLE template_difficulty_snapshots DROP CONSTRAINT template_difficulty_snapshots_algo_height_key`, false},
		{"wrong conflict target", `ALTER TABLE difficulty_snapshots DROP CONSTRAINT difficulty_snapshots_algo_height_key;
       ALTER TABLE difficulty_snapshots ADD UNIQUE(algo,height,recorded_at)`, false},
		{"deferred arbiter", `ALTER TABLE difficulty_snapshots DROP CONSTRAINT difficulty_snapshots_algo_height_key;
       ALTER TABLE difficulty_snapshots ADD UNIQUE(algo,height) DEFERRABLE`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := d.Pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err := tx.Exec(ctx, tc.change); err != nil {
				t.Fatal(err)
			}
			err = checkSchema(ctx, tx)
			if (err == nil) != tc.ok || (err != nil && !strings.Contains(err.Error(), "publication constraint")) {
				t.Fatalf("want accepted=%v, got %v", tc.ok, err)
			}
		})
	}
}

func TestRestoreTriggerState(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var privileged bool
	if err := d.Pool.QueryRow(ctx, "SELECT current_setting('is_superuser')::boolean").Scan(&privileged); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		relation string
		kind     int
		action   string
		ok       bool
	}{
		{"blocks", 9, "DISABLE", false},
		{"blocks", 17, "ENABLE REPLICA", false},
		{"outputs", 5, "DISABLE", false},
		{"outputs", 17, "ENABLE REPLICA", false},
		{"blocks", 9, "ENABLE ALWAYS", true},
	} {
		tx, err := d.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		var name string
		if err := tx.QueryRow(ctx, `
        SELECT tgname FROM pg_trigger t JOIN pg_constraint c ON c.oid=t.tgconstraint
        WHERE c.contype='f' AND c.conrelid='outputs'::regclass AND t.tgrelid=to_regclass($1)
        AND t.tgtype=$2`, tc.relation, tc.kind).Scan(&name); err != nil {
			t.Fatal(err)
		}
		if privileged {
			// CI and disposable local clusters can exercise a real interrupted restore.
			if _, err := tx.Exec(ctx, "ALTER TABLE "+tc.relation+" "+tc.action+" TRIGGER "+pgx.Identifier{name}.Sanitize()); err != nil {
				t.Fatal(err)
			}
		} else {
			// A regular schema owner cannot change internal triggers. Run
			// the same query against a session-local catalog fixture.
			if _, err := tx.Exec(ctx, "CREATE TEMP TABLE pg_trigger ON COMMIT DROP AS SELECT * FROM pg_catalog.pg_trigger WHERE tgrelid IN ('blocks'::regclass,'outputs'::regclass,'kernels'::regclass,'block_kernels'::regclass,'chain_state'::regclass)"); err != nil {
				t.Fatal(err)
			}
			state := map[string]string{"DISABLE": "D", "ENABLE REPLICA": "R", "ENABLE ALWAYS": "A"}[tc.action]
			if _, err := tx.Exec(ctx, "UPDATE pg_temp.pg_trigger SET tgenabled=$1 WHERE tgname=$2", state, name); err != nil {
				t.Fatal(err)
			}
		}
		err = checkSchema(ctx, tx)
		if (err == nil) != tc.ok || (err != nil && !strings.Contains(err.Error(), "publication constraint")) {
			t.Fatalf("%s trigger on %s: want accepted=%v, got %v", tc.action, tc.relation, tc.ok, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if privileged {
		tx, err := d.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
			t.Fatal(err)
		}
		if err := checkSchema(ctx, tx); err == nil {
			t.Fatal("replica session accepted for publication")
		}
	}
}

// A plan made with known heights can be fast while the reusable plan
// scans every block and child. Exercise the actual prepared SQL explicitly.
func TestServingBoundsGenericPlan(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `
    INSERT INTO blocks(height,hash,prev_hash,timestamp,pow_algo)
      SELECT n,n::text,(n-1)::text,n,'RXM' FROM generate_series(1,4096) n;
    INSERT INTO kernels(block_height,kernel_index) SELECT height,0 FROM blocks;
    INSERT INTO outputs(block_height,output_index) SELECT height,0 FROM blocks;
    INSERT INTO block_kernels(block_height) SELECT height FROM blocks;
    ANALYZE blocks; ANALYZE kernels; ANALYZE outputs; ANALYZE block_kernels;
    SET LOCAL plan_cache_mode = force_generic_plan;
    PREPARE test_bounds(bigint,bigint,text,text) AS `+servingBounds); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, BUFFERS)
     EXECUTE test_bounds(1,4096,'4096','genesis')`)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	plan := strings.Join(lines, "\n")
	if strings.Contains(plan, "Seq Scan") || !strings.Contains(plan, "Index") {
		t.Errorf("checkpoint verification scanned history\n%s", plan)
	}
}
