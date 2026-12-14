package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func TestHomepageSeparatesLiveAndRecordedMempool(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	clearSamples := func() {
		t.Helper()
		if _, err := d.Pool.Exec(context.Background(), "TRUNCATE mempool_snapshots"); err != nil {
			t.Error(err)
		}
	}
	clearSamples()
	t.Cleanup(clearSamples)
	seedBlock(t, d, 100)
	at := time.Now().UTC().Add(-5 * time.Second).Truncate(time.Microsecond)
	const recorded = `aria-label="Recorded mempool statistics"`
	const live = `aria-label="Mempool statistics"`
	const warning = "Live mempool stats unavailable"
	const history = `href="/mempool/history"`
	sample := func(at time.Time, n int32, weight int64) {
		t.Helper()
		err := d.InsertMempoolSnapshot(ctx, db.MempoolSnapshot{
			SnapshotTime: at, UnconfirmedTxs: n, ReorgTxs: 4, UnconfirmedWeight: weight,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	page := func(node tari.BaseNodeServer, path string) string {
		t.Helper()
		h := liveServer(t, d, nil, node)
		return getRoute(t, h.Handler(), path, 200).Body.String()
	}
	unavailable := &mempoolNode{}
	for _, tc := range []struct {
		name  string
		setup func()
	}{
		{"no samples", func() {}},
		{"expired", func() { sample(at.Add(-maxMempoolSampleAge), 8, 128) }},
		{"newest in future", func() {
			sample(at, 6, 48)
			sample(at.Add(2*time.Minute), 10, 2)
		}},
		{"newest rejected", func() {
			sample(at, 6, 48)
			if _, err := d.Pool.Exec(ctx, `INSERT INTO mempool_snapshots(snapshot_time,unconfirmed_weight) VALUES(now(),-1)`); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		clearSamples()
		tc.setup()
		body := page(unavailable, "/")
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(body, warning) || !strings.Contains(body, history) || strings.Contains(body, recorded) || strings.Contains(body, live) {
				t.Error("unavailable data should leave a warning and history link without counters")
			}
		})
	}
	clearSamples()
	sample(at, 23, 9851)
	sample(at, 0, 0)
	sample(at.Add(-time.Minute), 32, 33)
	body := page(unavailable, "/")
	for _, want := range []string{warning, recorded, history, `<td>0</td><td>4</td><td>0</td>`, `datetime="` + at.Format(time.RFC3339Nano) + `"`, at.Format("2006-01-02 15:04:05 UTC")} {
		if !strings.Contains(body, want) {
			t.Errorf("recorded panel lacks %q", want)
		}
	}
	if strings.Contains(body, live) {
		t.Error("recorded values labelled live")
	}
	sample(at.Add(time.Second), 17, 987654321)
	body = page(unavailable, "/")
	if !strings.Contains(body, `<td>17</td><td>4</td><td>987,654,321</td>`) {
		t.Error("latest aggregate not shown")
	}
	body = page(&mempoolNode{denyList: true}, "/")
	if strings.Contains(body, warning) || strings.Contains(body, recorded) || !strings.Contains(body, live) || !strings.Contains(body, "1,234,567") || strings.Contains(body, "987,654,321") {
		t.Error("live observation must win")
	}
	for _, body := range []string{
		page(nil, "/"),
		page(unavailable, "/?before=100"),
		page(unavailable, "/mempool"),
		page(unavailable, "/api/mempool"),
	} {
		if strings.Contains(body, recorded) || strings.Contains(body, "987,654,321") || strings.Contains(body, "987654321") {
			t.Error("recorded values leaked into another mode or a live answer")
		}
	}
}

func TestHomepageRecordedMempoolReadBound(t *testing.T) {
	d := openTestDB(t)
	tx, err := d.Pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(t.Context(), "LOCK TABLE mempool_snapshots IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	s := liveServer(t, d, nil, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	// A missing local timeout would wait for the parent deadline.
	stats, at := s.recordedMempoolStats(ctx)
	if stats != nil || at != nil || ctx.Err() != nil {
		t.Fatalf("fallback waited for parent or returned counters while blocked: %v %v %v", stats, at, ctx.Err())
	}
}
