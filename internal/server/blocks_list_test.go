package server

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// Current targets must match the indexed tip. Stale retrospective samples
// cannot override a mined target on the canonical branch.
func TestHandleBlocksList_AlgoGlanceCurrentDifficulty_SourcedFromTemplateSnapshots(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	// Isolate this test from any other difficulty-snapshot data left behind by other
	// tests sharing this package's test database.
	if _, err := d.Pool.Exec(ctx, `TRUNCATE TABLE difficulty_snapshots, template_difficulty_snapshots`); err != nil {
		t.Fatalf("truncate difficulty snapshot tables: %v", err)
	}

	recordedAt := time.Now().UTC()

	// This sample predates publication. A running checkpoint would
	// already reject a retrospective write for an unmined height.
	if _, err := d.UpsertDifficultySnapshot(ctx, db.DifficultySnapshot{
		Algo:       "RXM",
		Height:     100,
		Difficulty: 11_111,
		RecordedAt: recordedAt,
	}); err != nil {
		t.Fatalf("UpsertDifficultySnapshot: %v", err)
	}

	if err := publishFixture(ctx, d, db.Block{Height: 99, Hash: "aa", PowAlgo: "RXM", Difficulty: 33333}); err != nil {
		t.Fatal(err)
	}

	// New forward-looking table: must be what "Current block diff" shows.
	if _, err := d.UpsertTemplateDifficultySnapshot(ctx, db.TemplateDifficultySnapshot{
		Algo:             "RXM",
		Height:           100,
		TargetDifficulty: 22_222, ParentHash: "aa",
		Reward:     1,
		RecordedAt: recordedAt,
	}); err != nil {
		t.Fatalf("UpsertTemplateDifficultySnapshot: %v", err)
	}

	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	req := httptest.NewRequest("GET", "/", nil)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	html := string(body)

	wantRow := "<tr><td>RXM</td><td>1</td><td>33,333.00</td><td>22,222</td><td>33,333</td><td>—</td></tr>"
	if !strings.Contains(html, wantRow) {
		t.Errorf("expected rendered page to contain algo-glance row %q, body:\n%s", wantRow, html)
	}
}
