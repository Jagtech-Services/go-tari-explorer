package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func getRoute(t *testing.T, handler http.Handler, path string, code int) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
	if rec.Code != code {
		t.Fatalf("%s status %d, want %d: %.250s", path, rec.Code, code, rec.Body.String())
	}
	return rec
}

func TestReadinessAndExactAPI(t *testing.T) {
	ctx := context.Background()
	d := openTestDB(t)
	s, err := New(d, nil, "", txsearch.New(d, nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	getRoute(t, h, "/api/ready", 503)
	getRoute(t, h, "/api/health", 200)
	getRoute(t, h, "/api/missing", 404)
	getRoute(t, h, "/health", 404)
	getRoute(t, h, "/api/blocks/18446744073709551615", 400)
	wide := uint64(math.MaxUint64)
	row := db.IndexedBlock{Block: db.Block{Hash: "abc", PowAlgo: "RXM", Difficulty: wide, Nonce: wide, RewardMicroMinotari: wide, AdjustedDifficulty: &wide, OutputCount: 1}, Outputs: []db.Output{{Maturity: wide, Commitment: []byte(strings.Repeat("a", 32))}}}
	if err := d.Publish(ctx, db.ChainState{}, []db.IndexedBlock{row}, nil, "abc", "01"); err != nil {
		t.Fatal(err)
	}
	getRoute(t, h, "/api/ready", 200)
	rec := getRoute(t, h, "/api/blocks/0", 200)
	if rec.Header().Get("X-Index-Hash") != "abc" || rec.Header().Get("X-Index-Status") != "verified" {
		t.Fatalf("bad metadata %v", rec.Header())
	}
	var body struct {
		Block   map[string]any
		Outputs []map[string]any
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"nonce_exact", "difficulty_exact", "adjusted_difficulty_exact", "reward_micro_minotari_exact"} {
		if body.Block[name] != "18446744073709551615" {
			t.Errorf("incorrect %s: %v", name, body.Block[name])
		}
	}
	if body.Block["achieved_difficulty_exact"] != nil || body.Outputs[0]["maturity_exact"] != "18446744073709551615" {
		t.Fatal("invalid null or maturity projection")
	}
	for _, path := range []string{"/api/analysis/rewards-by-algo?from=0&to=0", "/api/analysis/rewards-by-pool?to=0", "/api/blocks"} {
		if !strings.Contains(getRoute(t, h, path, 200).Body.String(), `_exact":"18446744073709551615"`) {
			t.Fatal("no exact result", path)
		}
	}
	if !strings.Contains(getRoute(t, h, "/search?q="+strings.Repeat("61", 32), 200).Body.String(), `href="/blocks/0"`) {
		t.Fatal("missing indexed result with node unavailable")
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE chain_state SET verified_at=$1", time.Now().Add(-2*maxVerificationAge)); err != nil {
		t.Fatal(err)
	}
	getRoute(t, h, "/api/ready", 503)
	if getRoute(t, h, "/api/blocks", 200).Header().Get("X-Index-Status") != "stale" {
		t.Fatal("missing staleness indicator")
	}
	st, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Quarantine(ctx, st, "diagnostic details"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/ready", "/api/blocks", "/blocks/0", "/analysis/difficulty.png", "/"} {
		if strings.Contains(getRoute(t, h, path, 503).Body.String(), "diagnostic details") {
			t.Fatal("leaked internal diagnostics")
		}
	}
	getRoute(t, h, "/api/health", 200)
	if !strings.Contains(getRoute(t, h, "/metrics", 200).Body.String(), "explorer_quarantined 1") {
		t.Fatal("missing quarantine metric")
	}
}

type paymentLookup struct {
	txsearch.NodeSearcher
	err error
	ref *tari.PaymentReferenceResponse
}

func (p paymentLookup) SearchUtxos(context.Context, [][]byte) ([]*tari.HistoricalBlock, error) {
	return nil, p.err
}
func (p paymentLookup) SearchPaymentReferences(context.Context, []string) ([]*tari.PaymentReferenceResponse, error) {
	if p.ref == nil {
		return nil, nil
	}
	return []*tari.PaymentReferenceResponse{p.ref}, nil
}

func TestSearchOutageAndPartialReferences(t *testing.T) {
	d := openTestDB(t)
	if err := publishFixture(context.Background(), d, db.Block{Height: 17, Hash: strings.Repeat("ab", 32), PowAlgo: "RXM"}); err != nil {
		t.Fatal(err)
	}
	const key = "101f548c25fb661a08479e5a10d8a28b74064f376e7da303c748c5446abf7d80"
	outputHash := bytes.Repeat([]byte{0xb0}, 32)
	cases := []struct {
		lookup paymentLookup
		want   string
	}{
		{paymentLookup{err: fmt.Errorf("node down")}, "Search incomplete"},
		{paymentLookup{ref: &tari.PaymentReferenceResponse{
			IsSpent: true, SpentHeight: 17, SpentBlockHash: bytes.Repeat([]byte{0xab}, 32),
			SpentTimestamp: 1700000000, OutputHash: outputHash,
		}}, "Search incomplete"},
		{paymentLookup{ref: &tari.PaymentReferenceResponse{
			PaymentReferenceHex: key, BlockHeight: 17, BlockHash: bytes.Repeat([]byte{0xcc}, 32),
			OutputHash: outputHash, Commitment: bytes.Repeat([]byte{0x55}, 32), MinedTimestamp: 1700000000,
		}}, "node and the index disagree"},
	}
	for _, tc := range cases {
		s, err := New(d, nil, "", txsearch.New(d, tc.lookup), nil)
		if err != nil {
			t.Fatal(err)
		}
		body := getRoute(t, s.Handler(), "/search?q="+key, 200).Body.String()
		if strings.Contains(body, `href="/blocks/0"`) || !strings.Contains(body, tc.want) || strings.Contains(body, "No kernel, output") || tc.lookup.ref.GetBlockHeight() != 0 && strings.Contains(body, `href="/blocks/17"`) {
			t.Fatalf("incorrect reference presentation, expected %q", tc.want)
		}
	}
}

func TestChartUsesSnapshotStatus(t *testing.T) {
	d := openTestDB(t)
	s, e := New(d, nil, "", txsearch.New(d, nil), nil)
	if e != nil {
		t.Fatal(e)
	}
	// The snapshot began before the verification deadline. Simulate a
	// scan finishing after it without delaying the test or changing clocks.
	expired := time.Now().Add(-maxVerificationAge - time.Millisecond)
	st := db.ChainState{Initialized: true, Work: "01", VerifiedAt: &expired, Revision: 19}
	if indexStatus(st) != "stale" {
		t.Fatal("fixture should have expired")
	}
	req := httptest.NewRequest("GET", "/analysis/difficulty?from=1&to=2&bucket_size=1", nil)
	req = req.WithContext(context.WithValue(req.Context(), stateKey{}, st))
	w := httptest.NewRecorder()
	w.Header().Set("X-Index-Status", "verified")
	s.handleAnalysisChart(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "Index verified · heights 0 to 0 · revision 19") {
		t.Fatalf("body and snapshot status diverged, code %d", w.Code)
	}
}
