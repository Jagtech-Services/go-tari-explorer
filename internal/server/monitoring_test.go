package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	w := getRoute(t, h, "/metrics", 200)
	if w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Header().Get("Content-Type"), "version=0.0.4") {
		t.Fatal("invalid scrape headers")
	}
	body := w.Body.String()
	if strings.Contains(body, "private") || strings.Contains(body, "infinity") {
		t.Fatal("internal diagnostics or identifier exposed")
	}
	return body
}

func checkGauges(t *testing.T, got string, expected ...string) {
	t.Helper()
	// An exclamation mark means the series must be absent.
	for _, line := range expected {
		if name, absent := strings.CutPrefix(line, "!"); absent {
			if strings.Contains(got, "\n"+name+" ") {
				t.Errorf("unexpected %q", name)
			}
		} else if !strings.Contains(got, "\n"+line+"\n") {
			t.Errorf("missing metric %q", line)
		}
	}
}

func TestMonitoringFailedDatabase(t *testing.T) {
	s, err := New(nil, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkGauges(t, scrape(t, s.Handler()),
		"explorer_ready 0", "explorer_index_check_success 0",
		"!explorer_index_height", "!explorer_index_start", "!explorer_quarantined",
		"!explorer_verification_present", "!explorer_last_verified_seconds",
		`explorer_poller_query_success{poller="mempool"} 0`,
		`explorer_poller_query_success{poller="template"} 0`,
		`!explorer_poller_sample_present{poller="mempool",algo="all"}`)
}

func TestMonitoringIndexTransitions(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	checkGauges(t, scrape(t, h), "explorer_ready 0", "explorer_index_check_success 1", "explorer_index_initialized 0",
		"explorer_verification_present 0", "!explorer_index_height", "!explorer_last_verified_seconds")
	row := db.IndexedBlock{Block: db.Block{Height: 0, Hash: "private_parent", PowAlgo: "RXT"}}
	if err := d.Publish(ctx, db.ChainState{}, []db.IndexedBlock{row}, nil, "private_parent", "01"); err != nil {
		t.Fatal(err)
	}
	checkGauges(t, scrape(t, h), "explorer_ready 1", "explorer_index_initialized 1", "explorer_index_start 0",
		"explorer_index_height 0", "explorer_verification_present 1", "explorer_quarantined 0")
	run := func(sql string) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	run("UPDATE chain_state SET verified_at=NULL")
	checkGauges(t, scrape(t, h), "explorer_ready 0", "explorer_index_check_success 1", "explorer_verification_present 0", "!explorer_last_verified_seconds")
	run("UPDATE chain_state SET verified_at=to_timestamp(1700000000)")
	checkGauges(t, scrape(t, h), "explorer_ready 0", "explorer_verification_present 1", "explorer_last_verified_seconds 1700000000")
	run("UPDATE chain_state SET verified_at=now()+interval '1 hour'")
	checkGauges(t, scrape(t, h), "explorer_ready 0", "explorer_verification_present 1")
	run("UPDATE chain_state SET verified_at=now(), tip_hash='private_wrong'")
	checkGauges(t, scrape(t, h), "explorer_ready 0", "explorer_index_check_success 0", "!explorer_index_height", "!explorer_last_verified_seconds")
	run("UPDATE chain_state SET tip_hash='private_parent'")
	checkGauges(t, scrape(t, h), "explorer_ready 1", "explorer_index_check_success 1")
	st, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Quarantine(ctx, st, "private_reason"); err != nil {
		t.Fatal(err)
	}
	checkGauges(t, scrape(t, h), "explorer_ready 0", "explorer_index_check_success 1", "explorer_quarantined 1")
}

func TestMonitoringPollerFailures(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	const reset = "TRUNCATE mempool_snapshots, template_difficulty_snapshots"
	if _, err := d.Pool.Exec(ctx, reset); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := d.Pool.Exec(context.Background(), reset); err != nil {
			t.Error(err)
		}
	})
	row := db.IndexedBlock{Block: db.Block{Height: 3, Hash: "private_tip", PowAlgo: "SHA3X"}}
	if err := d.Publish(ctx, db.ChainState{}, []db.IndexedBlock{row}, nil, "private_genesis", "01"); err != nil {
		t.Fatal(err)
	}
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	const (
		mq = `explorer_poller_query_success{poller="mempool"}`
		tq = `explorer_poller_query_success{poller="template"}`
		mp = `explorer_poller_sample_present{poller="mempool",algo="all"}`
		tp = `explorer_poller_sample_present{poller="template",algo="C29"}`
		mt = `explorer_poller_last_sample_seconds{poller="mempool",algo="all"}`
		tt = `explorer_poller_last_sample_seconds{poller="template",algo="C29"}`
	)
	checkGauges(t, scrape(t, h), mq+" 1", tq+" 1", mp+" 0", tp+" 0", "!"+mt, "!"+tt)
	at := time.Now().UTC().Truncate(time.Second)
	if err := d.InsertMempoolSnapshot(ctx, db.MempoolSnapshot{SnapshotTime: at}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.UpsertTemplateDifficultySnapshot(ctx, db.TemplateDifficultySnapshot{Height: 4, ParentHash: "private_tip", Algo: "C29", RecordedAt: at}); err != nil {
		t.Fatal(err)
	}
	ts := fmt.Sprintf(" %d", at.Unix())
	checkGauges(t, scrape(t, h), mq+" 1", tq+" 1", mp+" 1", tp+" 1", mt+ts, tt+ts,
		`explorer_poller_sample_present{poller="template",algo="RXT"} 0`,
		`!explorer_poller_last_sample_seconds{poller="template",algo="RXT"}`)
	// A PostgreSQL timestamp outside time.Time's finite domain makes
	// pgx fail the scan. The independent feed and index must keep working.
	if _, err := d.Pool.Exec(ctx, "INSERT INTO mempool_snapshots(snapshot_time) VALUES ('infinity')"); err != nil {
		t.Fatal(err)
	}
	checkGauges(t, scrape(t, h), "explorer_ready 1", mq+" 0", tq+" 1", "!"+mp, "!"+mt, tp+" 1", tt+ts)
	if _, err := d.Pool.Exec(ctx, `
        DELETE FROM mempool_snapshots WHERE snapshot_time='infinity';
        UPDATE template_difficulty_snapshots SET recorded_at='infinity'`); err != nil {
		t.Fatal(err)
	}
	checkGauges(t, scrape(t, h), "explorer_ready 1", mq+" 1", tq+" 0", mp+" 1", mt+ts, "!"+tp, "!"+tt)
	getRoute(t, h, "/api/ready", http.StatusOK)
	if _, err := d.Pool.Exec(ctx, "UPDATE template_difficulty_snapshots SET recorded_at=$1", at); err != nil {
		t.Fatal(err)
	}
	checkGauges(t, scrape(t, h), "explorer_ready 1", mq+" 1", tq+" 1", mp+" 1", mt+ts, tp+" 1", tt+ts)
}
