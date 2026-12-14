package server

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolstats"
)

func poolResponse(t *testing.T, h http.Handler, path string, status int) string {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, path, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s: got %d expected %d (%s)", path, w.Code, status, w.Body.String())
	}
	if strings.HasPrefix(path, "/api/") {
		if !json.Valid(w.Body.Bytes()) {
			t.Fatalf("non-JSON response: %s", w.Body.String())
		}
		if (strings.HasPrefix(path, "/api/pool-blocks") || strings.HasPrefix(path, "/api/pool-network")) && w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s allows stale cache", path)
		}
	}
	if strings.Contains(w.Body.String(), "PRIVATE_MARKER") || strings.Contains(w.Body.String(), "finder") {
		t.Fatal("private source metadata exposed")
	}
	return w.Body.String()
}

func poolFixture(t *testing.T, network, history string) http.Handler {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			t.Error("user query forwarded")
		}
		switch r.URL.Path {
		case "/api/pool/stats":
			fmt.Fprint(w, `{"pool_statistics":{"hashRate":3000,"miners":0,"totalHashes":30,"lastBlockFoundTime":1700000000,"lastBlockFound":2,"totalBlocksFound":4,"roundHashes":12},"last_payment":0}`)
		case "/api/network/stats":
			fmt.Fprint(w, network)
		case "/api/pool/blocks":
			fmt.Fprint(w, history)
		default:
			t.Errorf("unexpected upstream request %s", r.URL)
		}
	}))
	t.Cleanup(srv.Close)
	s, err := New(nil, poolstats.NewHTTPClient(srv.URL, nil), "https://user:PRIVATE_MARKER@pool.example/PRIVATE_MARKER?token=PRIVATE_MARKER", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s.Handler()
}

func TestPoolReportsUIAndJSON(t *testing.T) {
	hash := strings.Repeat("a", 64)
	tip := fmt.Sprintf(`{"height":12,"hash":"%s","difficulty":9007199254740993,"value":9876000001,"ts":1700000000,"expiry":%d}`, hash, time.Now().Add(time.Minute).UnixMilli())
	row := `{"ts":"1700000000123","hash":"` + hash + `","diff":"9007199254740993","shares":"18446744073709551615","height":2,"valid":true,"unlocked":false,"pool_type":"pplns","value":"1234567","finder":"PRIVATE_MARKER"}`
	earlier := strings.NewReplacer(hash, strings.Repeat("b", 64), "1700000000123", "1699999999000", `"height":2`, `"height":1`).Replace(row)
	h := poolFixture(t, tip, "["+earlier+","+row+"]")
	html := poolResponse(t, h, "/pool-stats", 200)
	for _, want := range []string{"https://pool.example", "3.00 KH/s", "9,007,199,254,740,993", "18,446,744,073,709,551,615", "1.234567 XTM", "9,876.000001 XTM", "2023-11-14 22:13:20.123", hash, "/api/pool-blocks", "/api/pool-network"} {
		if !strings.Contains(html, want) {
			t.Errorf("missing %q in HTML", want)
		}
	}
	if strings.Contains(html, `href="/blocks/`) {
		t.Fatal("unverified external block linked by height")
	}
	network := poolResponse(t, h, "/api/pool-network", 200)
	for _, want := range []string{`"source":"external_pool"`, `"height":"12"`, `"difficulty":"9007199254740993"`, `"timestamp":"2023-11-14T22:13:20Z"`} {
		if !strings.Contains(network, want) {
			t.Errorf("missing %s in %s", want, network)
		}
	}
	blocks := poolResponse(t, h, "/api/pool-blocks?limit=1", 200)
	if strings.Count(blocks, `"hash"`) != 1 || !strings.Contains(blocks, `"height":"2"`) || !strings.Contains(blocks, `"shares":"18446744073709551615"`) || !strings.Contains(blocks, `"unlocked":false`) {
		t.Fatalf("bad limited history: %s", blocks)
	}
	if all := poolResponse(t, h, "/api/pool-blocks", 200); strings.Count(all, `"hash"`) != 2 {
		t.Fatal(all)
	}
}

func TestPoolUnavailableAndEmptyStates(t *testing.T) {
	h := poolFixture(t, "null", "[]")
	if html := poolResponse(t, h, "/pool-stats", 200); !strings.Contains(html, "Network report unavailable") || !strings.Contains(html, "no recent blocks") || !strings.Contains(html, "3.00 KH/s") {
		t.Fatal("failed feed hid valid panels or fabricated data")
	}
	if body := poolResponse(t, h, "/api/pool-blocks", 200); !strings.Contains(body, `"blocks":[]`) {
		t.Fatal(body)
	}
	poolResponse(t, h, "/api/pool-network", 503)
	h = poolFixture(t, "{}", "null")
	if html := poolResponse(t, h, "/pool-stats", 200); !strings.Contains(html, "block history unavailable") || !strings.Contains(html, "3.00 KH/s") {
		t.Fatal("invalid history rendered as empty")
	}
	poolResponse(t, h, "/api/pool-blocks", 503)
}

func TestPoolDisabledAndBadQueries(t *testing.T) {
	s, err := New(nil, nil, "https://PRIVATE_MARKER.example", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, path := range []string{"/api/pool-network", "/api/pool-blocks"} {
		poolResponse(t, h, path, 503)
	}
	if html := poolResponse(t, h, "/pool-stats", 200); !strings.Contains(html, "Pool activity unavailable") || !strings.Contains(html, "history unavailable") {
		t.Fatal("missing explicit unavailable status")
	}
	for _, q := range []string{"limit=0", "limit=26", "limit=1&limit=2", "limit=1&other=3", "limit=", "limit=bad", "limit=%GG", "limit=999999999999999999999", "limit=-1"} {
		poolResponse(t, h, "/api/pool-blocks?"+q, 400)
	}
	poolResponse(t, h, "/api/pool-network?height=1", 400)
}

func TestCoinbaseSuffixViews(t *testing.T) {
	for _, tc := range []struct {
		kind                 uint32
		extra, label, suffix string
	}{
		{0, "label\x00hidden", "—", ""},
		{1, "", "—", ""},
		{1, "legacy", "legacy", ""},
		{1, "empty\x00", "empty", ""},
		{1, "tag\x00AB\x00D", "tag", "41420044"},
		{1, "tag\xff\x00X", "0x746167ff", "58"},
		{1, "label\x00123456789", "label", "3132333435363738"},
	} {
		o := outputView{db.Output{OutputType: tc.kind, CoinbaseExtra: []byte(tc.extra)}}
		if o.CoinbaseLabelDisplay() != tc.label || o.CoinbaseSuffixDisplay() != tc.suffix {
			t.Errorf("bad output for %q", tc.extra)
		}
	}
}

func TestCoinbaseSuffixRoundTrip(t *testing.T) {
	d := openTestDB(t)
	extra := []byte("JagtechE0\x00AB\x00D")
	label := poolattr.ResolveCoinbases([][]byte{extra})
	if label != "JagtechE0" {
		t.Fatal(label)
	}
	block := db.Block{Height: 10, Hash: strings.Repeat("a", 64), PrevHash: strings.Repeat("b", 64), PowAlgo: "RXT", PowAlgoRaw: 2, PoolTag: &label, OutputCount: 2}
	outputs := []db.Output{{Index: 0, OutputType: 1, CoinbaseExtra: extra}, {Index: 1, OutputType: 0}}
	if err := d.Publish(t.Context(), db.ChainState{}, []db.IndexedBlock{{Block: block, Outputs: outputs}}, nil, strings.Repeat("c", 64), "0100"); err != nil {
		t.Fatal(err)
	}
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	html := poolResponse(t, h, "/blocks/10", 200)
	if !strings.Contains(html, "Instance suffix (hex)") || !strings.Contains(html, "41420044") || strings.Contains(html, "JagtechE0AB") {
		t.Fatal("suffix missing or incorporated into label")
	}
	body := poolResponse(t, h, "/api/blocks/10", 200)
	if strings.Count(body, `"instance_suffix"`) != 1 || !strings.Contains(body, `"instance_suffix":"41420044"`) || !strings.Contains(body, base64.StdEncoding.EncodeToString(extra)) || !strings.Contains(body, `"pool_tag":"JagtechE0"`) {
		t.Fatal("output metadata or attribution changed")
	}
	stored, err := d.GetOutputsForBlock(t.Context(), 10)
	if err != nil || len(stored) != 2 || !bytes.Equal(stored[0].CoinbaseExtra, extra) {
		t.Fatal("raw coinbase lost")
	}
}
