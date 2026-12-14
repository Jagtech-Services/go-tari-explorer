package db

import (
	"context"
	"strings"
	"testing"
	"time"
)

func openObservationTestDB(t *testing.T) *DB {
	t.Helper()
	d := openTestDB(t)
	if _, err := d.Pool.Exec(t.Context(), "TRUNCATE mempool_snapshots, template_difficulty_snapshots"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// A retained checkpoint would constrain subsequent template writes
		// when the snapshot suites use the same disposable database.
		if _, err := d.Pool.Exec(context.Background(), "TRUNCATE blocks, mempool_snapshots, template_difficulty_snapshots CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return d
}

func TestObservationSnapshots(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	if ts, err := d.MempoolObservation(ctx); ts != nil || err != nil {
		t.Fatalf("empty mempool history: %v %v", ts, err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	earlier := now.Add(-time.Minute)
	for _, at := range []time.Time{now, earlier} {
		if err := d.InsertMempoolSnapshot(ctx, MempoolSnapshot{SnapshotTime: at}); err != nil {
			t.Fatal(err)
		}
	}
	if ts, err := d.MempoolObservation(ctx); err != nil || ts == nil || !ts.Equal(now) {
		t.Fatalf("out-of-order observations: %v %v", ts, err)
	}
	check := func(want map[string]time.Time) {
		t.Helper()
		got, err := d.TemplateObservations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		expected := map[string]bool{"C29": true, "RXM": true, "RXT": true, "SHA3X": true}
		for _, v := range got {
			if !expected[v.Algo] {
				t.Fatalf("duplicate or unrecognized algo %q", v.Algo)
			}
			delete(expected, v.Algo)
			value, present := want[v.Algo]
			if (v.RecordedAt != nil) != present || present && !v.RecordedAt.Equal(value) {
				t.Fatalf("unexpected time for %s: %v", v.Algo, v.RecordedAt)
			}
		}
		if len(expected) != 0 {
			t.Fatalf("missing labels %v", expected)
		}
	}
	check(nil)
	for _, row := range []TemplateDifficultySnapshot{
		{Algo: "RXT", Height: 10, ParentHash: "parent", RecordedAt: now},
		{Algo: "RXM", Height: 10, ParentHash: "parent", RecordedAt: earlier},
		{Algo: "SHA3X", Height: 10, ParentHash: "orphan", RecordedAt: now},
		{Algo: "C29", Height: 9, ParentHash: "parent", RecordedAt: now},
		{Algo: "unknown", Height: 10, ParentHash: "parent", RecordedAt: now},
	} {
		if _, err := d.UpsertTemplateDifficultySnapshot(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	check(nil)
	block := IndexedBlock{Block: Block{Height: 9, Hash: "parent", PowAlgo: "RXT"}}
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{block}, nil, "genesis", "01"); err != nil {
		t.Fatal(err)
	}
	check(map[string]time.Time{"RXT": now, "RXM": earlier})
	if _, err := d.UpsertTemplateDifficultySnapshot(ctx, TemplateDifficultySnapshot{Algo: "RXM", Height: 10, ParentHash: "parent", RecordedAt: now}); err != nil {
		t.Fatal(err)
	}
	check(map[string]time.Time{"RXT": now, "RXM": now})
	st, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next := IndexedBlock{Block: Block{Height: 10, Hash: "next", PrevHash: "parent", PowAlgo: "RXM"}}
	if err := d.Publish(ctx, st, []IndexedBlock{next}, nil, "genesis", "02"); err != nil {
		t.Fatal(err)
	}
	check(nil)
}

// Exercise the production statements with real cardinality and the default
// planner. The fixture is rolled back without retaining historical rows.
func TestObservationIndexPlans(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	block := IndexedBlock{Block: Block{Height: 8191, Hash: "8191", PowAlgo: "RXT"}}
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{block}, nil, "genesis", "01"); err != nil {
		t.Fatal(err)
	}
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
        INSERT INTO mempool_snapshots(snapshot_time)
           SELECT now()-n*interval '1 second' FROM generate_series(1,32768) AS n;
        INSERT INTO template_difficulty_snapshots(algo,height,parent_hash,target_difficulty,reward,recorded_at)
           SELECT a,n,(n-1)::text,10,1,now() FROM generate_series(1,8192) AS n
           CROSS JOIN unnest(ARRAY['RXT','RXM','C29','SHA3X']) AS a;
        ANALYZE mempool_snapshots;
        ANALYZE template_difficulty_snapshots;
        SET LOCAL plan_cache_mode=force_generic_plan;
        PREPARE history(timestamptz,timestamptz,int) AS `+mempoolHistorySQL); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		table, query string
		args         []any
	}{
		{"mempool_snapshots", mempoolObservationSQL, nil},
		{"mempool_snapshots", "EXECUTE history(now()-interval '15 minutes',now(),1001)", nil},
		{"template_difficulty_snapshots", templateObservationSQL, []any{[]string{"RXM", "RXT", "SHA3X", "C29"}}},
	} {
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE,BUFFERS,COSTS OFF,TIMING OFF) "+tc.query, tc.args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		t.Log(plan.String())
		if strings.HasPrefix(tc.query, "EXECUTE history") && !strings.Contains(plan.String(), "Index Cond:") {
			t.Error("history bounds were applied after scanning unrelated rows")
		}
		if strings.Contains(plan.String(), "Seq Scan on "+tc.table) || !strings.Contains(plan.String(), "Index") {
			t.Errorf("expected indexed access to %s", tc.table)
		}
	}
}

func TestLatestMempoolSnapshot(t *testing.T) {
	d := openObservationTestDB(t)
	ctx := t.Context()
	if result, err := d.LatestMempoolSnapshot(ctx); result != nil || err != nil {
		t.Fatalf("empty history = %v, %v", result, err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond)
	for _, snapshot := range []MempoolSnapshot{
		{SnapshotTime: at, UnconfirmedTxs: 12},
		{SnapshotTime: at, UnconfirmedTxs: 9, ReorgTxs: 2, UnconfirmedWeight: 1234},
		{SnapshotTime: at.Add(-time.Second), UnconfirmedTxs: 24},
	} {
		if err := d.InsertMempoolSnapshot(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
	}
	got, err := d.LatestMempoolSnapshot(ctx)
	if err != nil || got == nil || got.ID <= 0 || !got.SnapshotTime.Equal(at) ||
		got.UnconfirmedTxs != 9 || got.ReorgTxs != 2 || got.UnconfirmedWeight != 1234 {
		t.Fatalf("latest sample = %+v, %v", got, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if row, err := d.LatestMempoolSnapshot(cancelled); err == nil || row != nil {
		t.Fatalf("cancelled query returned %+v, %v", row, err)
	}
}
