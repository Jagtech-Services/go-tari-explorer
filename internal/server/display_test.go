package server

import (
	"encoding/hex"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
)

func TestDisplayIndexCoverageAndLinks(t *testing.T) {
	d := openTestDB(t)
	raw, err := hex.DecodeString(fullSig)
	if err != nil {
		t.Fatal(err)
	}
	genesis := strings.Repeat("01", 32)
	rows := []db.IndexedBlock{
		{Block: db.Block{Hash: genesis, PowAlgo: "RXM"}},
		{
			Block: db.Block{Height: 1, Hash: strings.Repeat("02", 32), PrevHash: genesis,
				PowAlgo: "RXM", Difficulty: math.MaxUint64, KernelCount: 1},
			Kernels: []db.Kernel{{ExcessSigNonce: raw[:32], ExcessSigSignature: raw[32:]}},
		},
	}
	if err := d.Publish(t.Context(), db.ChainState{}, rows, nil, genesis, "01"); err != nil {
		t.Fatal(err)
	}
	verified := time.Now().UTC().Add(-2 * maxVerificationAge).Truncate(time.Second)
	if _, err := d.Pool.Exec(t.Context(), "UPDATE chain_state SET verified_at=$1", verified); err != nil {
		t.Fatal(err)
	}
	h := liveServer(t, d, txsearch.New(d, nil), nil).Handler()
	for _, path := range []string{"/", "/blocks/1", "/search?q=" + fullSig, "/search?q=" + strings.Repeat("aa", 32)} {
		r := getRoute(t, h, path, 200)
		body := r.Body.String()
		if r.Header().Get("X-Index-Status") != "stale" ||
			!strings.Contains(body, "Indexed heights 0–1 · stale · last verified "+verified.Format("2006-01-02 15:04:05 UTC")) ||
			!strings.Contains(body, `href="/api/ready"`) {
			t.Errorf("%s: missing stale coverage", path)
		}
		if strings.Contains(body, `href="/tx-state?`) {
			t.Errorf("%s: offered disabled live check", path)
		}
	}
	indexed := getRoute(t, h, "/blocks/0", 200).Body.String()
	if strings.Contains(indexed, "outside indexed coverage") || !strings.Contains(indexed, "Genesis block (no parent)") {
		t.Error("genesis incorrectly marked as missing its parent")
	}
	live := liveServer(t, d, nil, liveRPC{}).Handler()
	body := getRoute(t, live, "/blocks/1", 200).Body.String()
	for _, want := range []string{`href="/blocks/0"`, `href="/tx-state?excess_sig=` + fullSig + `"`,
		"18,446,744,073,709,551,615", `aria-labelledby="kernels" tabindex="0"`, "Scroll horizontally"} {
		if !strings.Contains(body, want) {
			t.Errorf("block detail missing %q", want)
		}
	}
}

func TestDisplayPoolZeroAndDisabled(t *testing.T) {
	s, err := New(nil, &fakePoolStatsProvider{}, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	zero := poolResponse(t, s.Handler(), "/pool-stats", 200)
	if !strings.Contains(zero, `Last block found</div><div class="value">—</div>`) {
		t.Error("pool with no blocks reported a last block")
	}
	s.PoolStats = nil
	disabled := poolResponse(t, s.Handler(), "/pool-stats", 200)
	if !strings.Contains(disabled, "reports are disabled") || strings.Contains(disabled, `href="/api/pool-network"`) {
		t.Error("disabled reports should explain why they are unavailable and omit disabled endpoints")
	}
}

func TestDisplayAppliedReportBounds(t *testing.T) {
	d := openTestDB(t)
	pool := "A&B"
	seedBlockFull(t, d, 10021, "RXM", &pool, 17)
	if err := d.InsertMempoolSnapshot(t.Context(), db.MempoolSnapshot{
		SnapshotTime: time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatal(err)
	}
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, tc := range []struct {
		path, summary string
		empty         bool
	}{
		{"/analysis/difficulty", "Report range · heights 21 to 10,021 inclusive · 1,000 heights per bucket", false},
		{"/analysis/pool-algo-breakdown?from=10021&to=10021&bucket_size=1&pool=A%26B", "Report range · heights 10,021 to 10,021 inclusive · 1 height per bucket · Pool A&amp;B", false},
		{"/analysis/difficulty?to=0", "Report range · heights 0 to 0 inclusive · 1,000 heights per bucket", true},
		{"/mempool/history?to=2026-01-02T05:00:00.123456%2B02:00", "Report interval (UTC) · 2026-01-02T02:45:00.123456Z to 2026-01-02T03:00:00.123456Z inclusive", false},
	} {
		body := chartRequest(t, h, tc.path, 200).Body.String()
		if !strings.Contains(body, `class="search-form" method="get" autocomplete="off"`) ||
			!strings.Contains(body, `<p id="report-range">`+tc.summary+"</p>") {
			t.Errorf("%s: missing applied range or form history protection", tc.path)
		}
		if !tc.empty && strings.Count(body, `aria-describedby="report-range"`) != 2 {
			t.Errorf("%s: range should describe both chart and table", tc.path)
		}
	}
}

func TestOutputTypeLabels(t *testing.T) {
	for id, want := range []string{
		"STANDARD", "COINBASE", "BURN", "VALIDATOR_NODE_REGISTRATION",
		"CODE_TEMPLATE_REGISTRATION", "SIDECHAIN_CHECKPOINT", "SIDECHAIN_PROOF",
		"VALIDATOR_NODE_EXIT", "UNKNOWN(8)",
	} {
		if got := (outputView{db.Output{OutputType: uint32(id)}}).OutputTypeDisplay(); got != want {
			t.Errorf("output type %d: got %q, want %q", id, got, want)
		}
	}
}

func TestDisplayTargetMeansPreservesDigits(t *testing.T) {
	d := openTestDB(t)
	for i, v := range []uint64{266729157575788728, 245259033930387730, 249843120321461031} {
		seedBlockFull(t, d, uint64(i), "SHA3X", nil, v)
	}
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, path := range []string{"/", "/analysis/difficulty?from=0&to=2&bucket_size=10"} {
		html := getRoute(t, h, path, 200).Body.String()
		if !strings.Contains(html, "<td>253,943,770,609,212,496.33</td>") {
			t.Errorf("%s: lost target digits", path)
		}
	}
	result := getRoute(t, h, "/api/analysis/difficulty?from=0&to=2&bucket_size=10", 200)
	rows := decodeJSON[[]map[string]any](t, result)
	if len(rows) != 1 || rows[0]["sha3x_decimal"] != "253943770609212496.33" ||
		rows[0]["sha3x"] != float64(253943770609212512) {
		t.Fatal("target mean missing numeric or decimal representation")
	}
	for _, key := range []string{"rxm", "rxm_decimal", "rxt", "rxt_decimal", "c29", "c29_decimal"} {
		if v, ok := rows[0][key]; !ok || v != nil {
			t.Errorf("%s should be explicitly null", key)
		}
	}
}
