package db

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func retentionRequest(feed string, batch int, apply bool) RetentionRequest {
	return RetentionRequest{Feed: feed, Before: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), Batch: batch, Apply: apply}
}

func retentionBatch(t *testing.T, d *DB, r RetentionRequest, selected int, more bool) {
	t.Helper()
	got, err := d.RetainObservations(t.Context(), r)
	deleted := 0
	if r.Apply {
		deleted = selected
	}
	if err != nil || got.RetentionRequest != r || got.Selected != selected || got.Deleted != deleted || got.More != more {
		t.Fatalf("retention %+v error=%v expected selected=%d deleted=%d more=%v", got, err, selected, deleted, more)
	}
}

func retentionExec(t *testing.T, d *DB, sql string) {
	t.Helper()
	if _, err := d.Pool.Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
}

func TestRetentionMempool(t *testing.T) {
	d := openObservationTestDB(t)
	retentionExec(t, d, `
    INSERT INTO mempool_snapshots(snapshot_time,unconfirmed_txs) VALUES
      ('2018-01-01',10), ('2017-01-01',11), ('2017-01-01',12), ('2019-01-01',13),
      ('2019-01-01',14), (now()+interval '1 day',15), ('-infinity',16), ('infinity',17);`)
	check := func(want ...int32) {
		t.Helper()
		var got []int32
		if err := d.Pool.QueryRow(t.Context(), "SELECT array_agg(unconfirmed_txs ORDER BY id) FROM mempool_snapshots").Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("remaining %v want %v", got, want)
		}
	}
	req := retentionRequest(RetentionMempool, 1, false)
	retentionBatch(t, d, req, 1, true)
	check(10, 11, 12, 13, 14, 15, 16, 17)
	req.Apply = true
	retentionBatch(t, d, req, 1, true)
	check(10, 12, 13, 14, 15, 16, 17)
	req.Batch = 2
	retentionBatch(t, d, req, 2, false)
	retentionBatch(t, d, req, 0, false)
	check(13, 14, 15, 16, 17)
	retentionExec(t, d, "INSERT INTO mempool_snapshots(snapshot_time,unconfirmed_txs) VALUES ('2020-01-01T00:00:00Z',18), ('2021-01-01',19)")
	retentionBatch(t, d, req, 2, false)
	check(15, 16, 17, 18, 19)
}

func TestRetentionTemplateProtections(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	req := retentionRequest(RetentionTemplates, 1, true)
	if _, err := d.RetainObservations(ctx, req); err == nil {
		t.Fatal("accepted missing checkpoint")
	}
	row := IndexedBlock{Block: Block{Height: 20, Hash: "tip", PowAlgo: "C29"}}
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{row}, nil, "genesis", "01"); err != nil {
		t.Fatal(err)
	}
	prior, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	retentionExec(t, d, `
      TRUNCATE difficulty_snapshots;
      INSERT INTO difficulty_snapshots(algo,height,difficulty,recorded_at) VALUES('C29',20,1,'2010-01-01');
      INSERT INTO mempool_snapshots(snapshot_time) VALUES('2010-01-01');
      INSERT INTO template_difficulty_snapshots(algo,height,target_difficulty,reward,recorded_at,parent_hash)
        SELECT 'unknown',n,1,1,'2010-01-01','old' FROM generate_series(1,1200)n;
      INSERT INTO template_difficulty_snapshots(algo,height,target_difficulty,reward,recorded_at,parent_hash) VALUES
        ('C29',1,1,1,'2011-01-01','tip'),
        ('C29',2,1,1,'2012-01-01','old'),
        ('C29',3,1,1,'2019-01-01','old'),
        ('C29',4,1,1,'2019-01-01','old'),
        ('C29',21,1,1,'2011-01-01','tip'),
        ('SHA3X',5,1,1,'2011-01-01','old'),
        ('SHA3X',6,1,1,'2013-01-01','old'),
        ('SHA3X',7,1,1,'2012-01-01','old'),
        ('RXM',8,1,1,'2012-01-01','old'),
        ('RXT',9,1,1,'2013-01-01','old'),
        ('RXT',10,1,1,now()+interval '2 days','old');`)
	t.Cleanup(func() {
		if _, err := d.Pool.Exec(context.Background(), "TRUNCATE difficulty_snapshots"); err != nil {
			t.Error(err)
		}
	})
	req.Apply = false
	retentionBatch(t, d, req, 1, true)
	req.Apply = true
	retentionBatch(t, d, req, 1, true)
	retentionBatch(t, d, req, 1, false)
	retentionBatch(t, d, req, 0, false)
	var kept []int64
	var intact bool
	if err := d.Pool.QueryRow(ctx, `SELECT array_agg(height ORDER BY height) FILTER (WHERE algo<>'unknown'),
        count(*) FILTER (WHERE algo='unknown')=1200 AND
        (SELECT count(*) FROM mempool_snapshots)=1 AND (SELECT count(*) FROM difficulty_snapshots)=1
        FROM template_difficulty_snapshots`).Scan(&kept, &intact); err != nil {
		t.Fatal(err)
	}
	st, err := d.ChainState(ctx)
	if err != nil || !reflect.DeepEqual(prior, st) || !intact || !slices.Equal(kept, []int64{1, 3, 4, 6, 7, 8, 9, 10, 21}) {
		t.Fatalf("unexpected retained rows %v or checkpoint changes", kept)
	}
}

func TestRetentionRejectUnsafe(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	for _, r := range []RetentionRequest{
		retentionRequest("blocks", 1, true), retentionRequest("difficulty", 1, true),
		retentionRequest(RetentionMempool, 0, true), retentionRequest(RetentionMempool, 10001, true),
		{Feed: RetentionTemplates, Batch: 1, Before: time.Now().Add(-23 * time.Hour)},
		{Feed: RetentionMempool, Batch: 1},
	} {
		if _, err := d.RetainObservations(ctx, r); !errors.Is(err, ErrRetentionRequest) {
			t.Fatalf("%+v: %v", r, err)
		}
	}
	req := retentionRequest(RetentionMempool, 1, true)
	retentionExec(t, d, "INSERT INTO mempool_snapshots(snapshot_time) VALUES ('2011-01-01'), ('2012-01-01')")
	// A publisher, schema change or locked sample must stop the batch.
	for _, lock := range []string{"LOCK TABLE chain_state IN SHARE ROW EXCLUSIVE MODE", "LOCK TABLE mempool_snapshots IN ACCESS EXCLUSIVE MODE", "SELECT * FROM mempool_snapshots FOR UPDATE"} {
		tx, err := d.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, lock); err != nil {
			tx.Rollback(ctx)
			t.Fatal(err)
		}
		result, err := d.RetainObservations(ctx, req)
		if rollback := tx.Rollback(ctx); rollback != nil {
			t.Fatal(rollback)
		}
		if err == nil || result.Deleted != 0 {
			t.Fatalf("lock %s: %+v %v", lock, result, err)
		}
	}
	retentionBatch(t, d, retentionRequest(RetentionMempool, 1, false), 1, false)
	if err := d.Quarantine(ctx, ChainState{}, "diagnostic"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.RetainObservations(ctx, req); err == nil {
		t.Fatal("deleted during quarantine")
	}
}

func TestRetentionDetectNewCascade(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "CREATE TABLE retention_guard_fixture (snapshot bigint REFERENCES mempool_snapshots(id) ON DELETE CASCADE)"); err != nil {
		t.Fatal(err)
	}
	var safe bool
	if err := tx.QueryRow(ctx, retentionTargetSQL, "mempool_snapshots").Scan(&safe); err != nil || safe {
		t.Fatalf("unsafe target accepted: %v %v", safe, err)
	}
}

func TestRetentionConcurrentTemplateRefresh(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	row := IndexedBlock{Block: Block{Height: 5, Hash: "tip", PowAlgo: "RXT"}}
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{row}, nil, "genesis", "01"); err != nil {
		t.Fatal(err)
	}
	retentionExec(t, d, `INSERT INTO template_difficulty_snapshots(algo,height,target_difficulty,reward,recorded_at,parent_hash)
        VALUES ('RXT',1,1,1,'2012-01-01','a'), ('RXT',2,1,1,'2013-01-01','b')`)
	req := retentionRequest(RetentionTemplates, 1, false)
	retentionBatch(t, d, req, 1, false)
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO template_difficulty_snapshots(algo,height,target_difficulty,reward,recorded_at,parent_hash)
      VALUES ('RXT',1,10,1,now(),'a') ON CONFLICT (algo,height) DO UPDATE SET recorded_at=excluded.recorded_at,target_difficulty=excluded.target_difficulty`); err != nil {
		t.Fatal(err)
	}
	req.Apply = true
	if result, err := d.RetainObservations(ctx, req); err == nil || result.Deleted != 0 {
		t.Fatalf("deleted locked template %+v", result)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	retentionBatch(t, d, req, 0, false)
	var n int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM template_difficulty_snapshots").Scan(&n); err != nil || n != 2 {
		t.Fatalf("retained %d rows: %v", n, err)
	}
}

// A missing algorithm must not cause a reverse scan through every height.
// A sparse algorithm must not borrow a neighboring algorithm's protection
// boundary, even when their rows share the same index page.
func TestRetentionSparseTemplatePlan(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
        INSERT INTO template_difficulty_snapshots(id,algo,height,target_difficulty,reward,recorded_at)
          VALUES (1,'RXM',1,1,1,'2011-01-01');
        INSERT INTO template_difficulty_snapshots(id,algo,height,target_difficulty,reward,recorded_at)
          SELECT n+1,'RXT',n,1,1,'2012-01-01'::timestamptz+n*interval '1 second'
          FROM generate_series(1,32768)n;
        ANALYZE template_difficulty_snapshots;`); err != nil {
		t.Fatal(err)
	}
	args := []any{retentionRequest(RetentionTemplates, 1000, false).Before, 1001, 32768, "tip"}
	rows, err := tx.Query(ctx, retainTemplatesSQL, args...)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil || len(ids) != 1001 || ids[0] != 2 || ids[len(ids)-1] != 1002 {
		t.Fatalf("wrong retained boundary, %d rows: %v", len(ids), err)
	}

	var raw []byte
	if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE,COSTS OFF,TIMING OFF,FORMAT JSON) "+retainTemplatesSQL, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	type node struct {
		Table   string  `json:"Relation Name"`
		Rows    float64 `json:"Actual Rows"`
		Removed float64 `json:"Rows Removed by Filter"`
		Loops   float64 `json:"Actual Loops"`
		Plans   []node
	}
	var plans []struct{ Plan node }
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("invalid query plan: %v", err)
	}
	// Check the work done rather than pinning an exact planner node name.
	var visited float64
	var visit func(node)
	visit = func(n node) {
		if n.Table == "template_difficulty_snapshots" {
			visited += (n.Rows + n.Removed) * n.Loops
		}
		for _, p := range n.Plans {
			visit(p)
		}
	}
	visit(plans[0].Plan)
	t.Logf("sparse template plan visited approximately %.0f rows", visited)
	if visited < 1001 || visited > 4096 {
		t.Fatalf("unexpected work for 1,001 eligible rows: %s", raw)
	}
}

func TestRetentionHonorsReadOnlyDefault(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	retentionExec(t, d, "INSERT INTO mempool_snapshots(snapshot_time) VALUES ('2010-01-01'), ('2011-01-01')")
	cfg := d.Pool.Config()
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	readOnly := &DB{Pool: pool}
	req := retentionRequest(RetentionMempool, 1, false)
	retentionBatch(t, readOnly, req, 1, false)
	req.Apply = true
	if r, err := readOnly.RetainObservations(ctx, req); err == nil || r.Deleted != 0 {
		t.Fatalf("read-only setting overridden: %+v %v", r, err)
	}
	// The same batch must still be available to an authorized writer.
	retentionBatch(t, d, req, 1, false)
}
