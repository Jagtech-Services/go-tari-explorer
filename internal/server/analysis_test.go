package server

import (
	"context"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// testDSN returns the Postgres connection string to run these tests against, matching
// internal/db's own db_test.go convention (see that file's testDSN doc comment) -
// override with TARI_EXPLORER_TEST_POSTGRES_DSN in CI or a different local setup.
func testDSN() string {
	if v := os.Getenv("TARI_EXPLORER_TEST_POSTGRES_DSN"); v != "" {
		return v
	}
	return "postgres://postgres@localhost:5433/tari_explorer_txcheck_test?sslmode=disable&host=/workspace/pg-embed/sockets"
}

// openTestDB connects to testDSN(), runs migrations, and truncates every table these
// tests touch so each test starts from a clean slate. A missing default local database may skip a test.
// An explicitly configured but unreachable test database always fails it.
func openTestDB(t *testing.T) *db.DB {
	t.Helper()
	ctx := context.Background()

	d, err := db.Connect(ctx, testDSN())
	if err != nil {
		if os.Getenv("TARI_EXPLORER_TEST_POSTGRES_DSN") != "" {
			t.Fatal("server: configured test postgres is not reachable")
		}
		t.Skip("server: local test postgres is unavailable")
	}
	t.Cleanup(d.Close)

	if err := d.Migrate(ctx); err != nil {
		t.Fatalf("server: migrate: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, `TRUNCATE TABLE kernels, outputs, block_kernels, blocks CASCADE`); err != nil {
		t.Fatalf("server: truncate: %v", err)
	}
	return d
}

// seedBlock inserts a connected RXM fixture, spaced 30 seconds apart.
func seedBlock(t *testing.T, d *db.DB, height uint64) {
	t.Helper()
	seedBlockFull(t, d, height, "RXM", nil, 0)
}

// TestParseAnalysisParams_NoParams_DefaultsToLast10000Blocks proves that with no
// from/to query params, From defaults to maxHeight-10000 (not 0/full-history) and To
// defaults to maxHeight, sharing a single MaxIndexedHeight call for both defaults.
func TestParseAnalysisParams_NoParams_DefaultsToLast10000Blocks(t *testing.T) {
	d := openTestDB(t)
	seedBlock(t, d, 50_000)

	s := &Server{DB: d}
	r := httptest.NewRequest("GET", "/analysis/algo-distribution", nil)
	p, ok := s.analysisRequest(httptest.NewRecorder(), r)
	if !ok {
		t.Fatal("unexpected rejection")
	}

	if p.To != 50_000 {
		t.Errorf("To = %d, want 50000", p.To)
	}
	if p.From != 40_000 {
		t.Errorf("From = %d, want 40000", p.From)
	}
	if p.BucketSize != 1000 {
		t.Errorf("BucketSize = %d, want default 1000", p.BucketSize)
	}
}

// TestParseAnalysisParams_ExplicitFromZero_OverridesDefault proves an explicit
// ?from=0 is respected exactly (not overridden by the new last-10000-blocks default),
// even when the DB has plenty of blocks above the window size.
func TestParseAnalysisParams_ExplicitFromZero_OverridesDefault(t *testing.T) {
	d := openTestDB(t)
	seedBlock(t, d, 50_000)

	s := &Server{DB: d}
	r := httptest.NewRequest("GET", "/analysis/algo-distribution?from=0", nil)
	p, ok := s.analysisRequest(httptest.NewRecorder(), r)
	if !ok {
		t.Fatal("unexpected rejection")
	}

	if p.From != 0 {
		t.Errorf("From = %d, want 0 (explicit override)", p.From)
	}
	if p.To != 50_000 {
		t.Errorf("To = %d, want 50000", p.To)
	}
}

// TestParseAnalysisParams_ShortHistory_FromDefaultsToZero proves that when the
// indexed chain is shorter than the 10,000-block default window, From still defaults
// to 0 rather than underflowing/going negative.
func TestParseAnalysisParams_ShortHistory_FromDefaultsToZero(t *testing.T) {
	d := openTestDB(t)
	seedBlock(t, d, 500)

	s := &Server{DB: d}
	r := httptest.NewRequest("GET", "/analysis/algo-distribution", nil)
	p, ok := s.analysisRequest(httptest.NewRecorder(), r)
	if !ok {
		t.Fatal("unexpected rejection")
	}

	if p.From != 0 {
		t.Errorf("From = %d, want 0 (chain shorter than default window)", p.From)
	}
	if p.To != 500 {
		t.Errorf("To = %d, want 500", p.To)
	}
}

func TestParseAnalysisParams_EmptyTable_ZeroBounds(t *testing.T) {
	d := openTestDB(t)

	s := &Server{DB: d}
	r := httptest.NewRequest("GET", "/analysis/algo-distribution", nil)
	p, ok := s.analysisRequest(httptest.NewRecorder(), r)
	if !ok {
		t.Fatal("unexpected rejection")
	}

	if p.From != 0 {
		t.Errorf("From = %d, want 0 (empty table)", p.From)
	}
	if p.To != 0 {
		t.Errorf("To = %d, want %d", p.To, 0)
	}
}

func TestParseAnalysisParams_ExplicitToOnly_FromRelativeToRequestedEnd(t *testing.T) {
	d := openTestDB(t)
	seedBlock(t, d, 50_000)

	s := &Server{DB: d}
	r := httptest.NewRequest("GET", "/analysis/algo-distribution?to=12345", nil)
	p, ok := s.analysisRequest(httptest.NewRecorder(), r)
	if !ok {
		t.Fatal("unexpected rejection")
	}

	if p.To != 12345 {
		t.Errorf("To = %d, want 12345 (explicit)", p.To)
	}
	if p.From != 2345 {
		t.Errorf("From = %d, want 2345", p.From)
	}
}

// TestNewAnalysisTableView_CountSeries proves count-series values (e.g. per-algo block
// counts, as used by AlgoDistribution/PoolShare/PoolAlgoBreakdown) render as plain
// integers with no decimal point at all, never "12.00" or "12.0".
func TestNewAnalysisTableView_CountSeries(t *testing.T) {
	points := []chartrender.Point{
		{X: 1000, Series: map[string]float64{"RXM": 12, "RXT": 340, "C29": 0, "SHA3X": 7}},
	}
	order := []string{"RXM", "RXT", "C29", "SHA3X"}

	view := newAnalysisTableView(points, order, true)

	wantCols := []string{"Height", "RXM", "RXT", "C29", "SHA3X"}
	if len(view.Columns) != len(wantCols) {
		t.Fatalf("Columns = %v, want %v", view.Columns, wantCols)
	}
	for i, c := range wantCols {
		if view.Columns[i] != c {
			t.Errorf("Columns[%d] = %q, want %q", i, view.Columns[i], c)
		}
	}

	if len(view.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1", len(view.Rows))
	}
	row := view.Rows[0]
	wantValues := []string{"12", "340", "0", "7"}
	for i, want := range wantValues {
		if row.Values[i] != want {
			t.Errorf("Values[%d] = %q, want %q (no decimal point)", i, row.Values[i], want)
		}
	}
}

// TestNewAnalysisTableView_NonCountSeries proves non-count series values (difficulty,
// block-time seconds) retain 2 decimal places via strconv.FormatFloat, matching the
// existing AvgDifficultyDisplay/formatSecondsPtr convention.
func TestNewAnalysisTableView_NonCountSeries(t *testing.T) {
	points := []chartrender.Point{
		{X: 5000, Series: map[string]float64{"block time (s)": 123.456}},
	}
	order := []string{"block time (s)"}

	view := newAnalysisTableView(points, order, false)

	if len(view.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1", len(view.Rows))
	}
	got := view.Rows[0].Values[0]
	want := "123.46"
	if got != want {
		t.Errorf("Values[0] = %q, want %q", got, want)
	}
}

// TestNewAnalysisTableView_HeightAlwaysPlainInteger proves the bucket-start height
// (Point.X) always renders as a comma-grouped integer string, with no decimal point,
// even when float noise makes the input value slightly non-integral.
func TestNewAnalysisTableView_HeightAlwaysPlainInteger(t *testing.T) {
	points := []chartrender.Point{
		{X: 324576.0000000001, Series: map[string]float64{}},
	}

	view := newAnalysisTableView(points, nil, true)

	if len(view.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1", len(view.Rows))
	}
	got := view.Rows[0].Height
	want := "324,576"
	if got != want {
		t.Errorf("Height = %q, want %q", got, want)
	}
}

// TestNewAnalysisTableView_EmptyPoints proves an empty points slice never panics and
// produces a sane header-only result (zero data rows).
func TestNewAnalysisTableView_EmptyPoints(t *testing.T) {
	view := newAnalysisTableView(nil, []string{"RXM", "RXT"}, true)

	if view == nil {
		t.Fatal("newAnalysisTableView returned nil for empty points")
	}
	if len(view.Rows) != 0 {
		t.Errorf("len(Rows) = %d, want 0", len(view.Rows))
	}
	wantCols := []string{"Height", "RXM", "RXT"}
	if len(view.Columns) != len(wantCols) {
		t.Fatalf("Columns = %v, want %v", view.Columns, wantCols)
	}
}

// TestNewAnalysisTableView_EmptyPointsAndOrder proves an empty order slice (alongside
// empty points) also never panics, producing just the "Height" column.
func TestNewAnalysisTableView_EmptyPointsAndOrder(t *testing.T) {
	view := newAnalysisTableView(nil, nil, false)

	if view == nil {
		t.Fatal("newAnalysisTableView returned nil for empty points/order")
	}
	if len(view.Rows) != 0 {
		t.Errorf("len(Rows) = %d, want 0", len(view.Rows))
	}
	if len(view.Columns) != 1 || view.Columns[0] != "Height" {
		t.Errorf("Columns = %v, want [\"Height\"]", view.Columns)
	}
}

// TestNewRewardsTableView_RendersXTM proves reward-series values render as XTM via
// formatMicroMinotari (trailing-zero-trimmed, "X.0" floor, " XTM" suffix), not via
// either of formatSeriesValue's isCount/2-decimal-float paths - those would be off by
// a factor of 1e6 and missing the XTM unit entirely for a raw MicroMinotari value.
func TestNewRewardsTableView_RendersXTM(t *testing.T) {
	points := []chartrender.Point{
		{X: 1000, Series: map[string]float64{"RXM": 5_000_000, "RXT": 1_500_000, "C29": 0, "SHA3X": 1_000_000}},
	}
	order := []string{"RXM", "RXT", "C29", "SHA3X"}

	view := newRewardsTableView(points, order)

	wantCols := []string{"Height", "RXM", "RXT", "C29", "SHA3X"}
	if len(view.Columns) != len(wantCols) {
		t.Fatalf("Columns = %v, want %v", view.Columns, wantCols)
	}

	if len(view.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1", len(view.Rows))
	}
	row := view.Rows[0]
	wantValues := []string{"5.0 XTM", "1.5 XTM", "0.0 XTM", "1.0 XTM"}
	for i, want := range wantValues {
		if row.Values[i] != want {
			t.Errorf("Values[%d] = %q, want %q", i, row.Values[i], want)
		}
	}
}

// TestNewRewardsTableView_HeightAlwaysPlainInteger mirrors
// TestNewAnalysisTableView_HeightAlwaysPlainInteger for the rewards-specific
// table-shaping helper.
func TestNewRewardsTableView_HeightAlwaysPlainInteger(t *testing.T) {
	points := []chartrender.Point{
		{X: 324576.0000000001, Series: map[string]float64{}},
	}

	view := newRewardsTableView(points, nil)

	if len(view.Rows) != 1 {
		t.Fatalf("len(Rows) = %d, want 1", len(view.Rows))
	}
	got := view.Rows[0].Height
	want := "324,576"
	if got != want {
		t.Errorf("Height = %q, want %q", got, want)
	}
}

// TestNewRewardsTableView_EmptyPoints proves an empty points slice never panics and
// produces a sane header-only result, mirroring
// TestNewAnalysisTableView_EmptyPoints.
func TestNewRewardsTableView_EmptyPoints(t *testing.T) {
	view := newRewardsTableView(nil, []string{"Jagtech", "unknown"})

	if view == nil {
		t.Fatal("newRewardsTableView returned nil for empty points")
	}
	if len(view.Rows) != 0 {
		t.Errorf("len(Rows) = %d, want 0", len(view.Rows))
	}
	wantCols := []string{"Height", "Jagtech", "unknown"}
	if len(view.Columns) != len(wantCols) {
		t.Fatalf("Columns = %v, want %v", view.Columns, wantCols)
	}
}
