package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"html"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/chartrender"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

func TestAnalysisRangeLimits(t *testing.T) {
	s := &Server{}
	for _, query := range []string{"to=2&from=3", "to=2&from=-1", "to=2&from=1&from=0", "to=2&bucket_size=0", "to=1&bucket_size=no", "to=0&pool=a&pool=b", "to=0&pool=%00", "to=9007199254740992", "from=0&to=500000", "from=0&to=1000&bucket_size=1", "from=1&to=2000&bucket_size=2"} {
		for _, path := range []string{"/analysis/difficulty", "/analysis/difficulty.png", "/api/analysis/difficulty"} {
			r := httptest.NewRequest(http.MethodGet, path+"?"+query, nil)
			w := httptest.NewRecorder()
			if _, ok := s.analysisRequest(w, r); ok || w.Code != 400 || (strings.HasPrefix(path, "/api/") && !json.Valid(w.Body.Bytes())) {
				t.Errorf("expected 400 from %s?%s, got %d %q", path, query, w.Code, w.Body.String())
			}
		}
	}
	for _, query := range []string{"to=0", "from=0&to=499999&bucket_size=500", "from=1&to=1999&bucket_size=2"} {
		r := httptest.NewRequest(http.MethodGet, "/analysis/difficulty?"+query, nil)
		if _, ok := s.analysisRequest(httptest.NewRecorder(), r); !ok {
			t.Errorf("rejected valid bounds %s", query)
		}
	}
}

func TestAnalysisMissingIsDistinctFromZero(t *testing.T) {
	points := []chartrender.Point{
		{X: 0, Series: map[string]float64{"RXM": 0}},
		{X: 200, Series: map[string]float64{"RXT": 9007199254740993}, Exact: map[string]uint64{"RXT": 9007199254740993}},
	}
	rows := newRewardsTableView(points, []string{"RXM", "RXT"}).Rows
	if rows[0].Values[0] != "0.0 XTM" || rows[0].Values[1] != "n/a" || rows[1].Values[1] != "9,007,199,254.740993 XTM" {
		t.Fatalf("reward rows %+v", rows)
	}
	grid := (analysisParams{BucketSize: 100, To: 200}).chartGrid(points)
	if len(grid) != 3 || grid[1].X != 100 || len(grid[1].Series) != 0 {
		t.Fatalf("unindexed bucket must break the chart: %+v", grid)
	}
}

func chartRequest(t *testing.T, handler http.Handler, path string, status int) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != status {
		t.Fatalf("%s: status %d, expected %d, body %.240s", path, w.Code, status, w.Body.String())
	}
	return w
}

// Check the actual rendered HTML and standalone route against the same stable DB.
func checkChartPair(t *testing.T, handler http.Handler, path, query string) string {
	t.Helper()
	body := chartRequest(t, handler, path+query, 200).Body.String()
	const prefix = `src="data:image/png;base64,`
	if strings.Count(body, prefix) != 1 || !strings.Contains(body, `scope="row"`) {
		t.Fatalf("%s: missing chart or accessible table", path)
	}
	_, rest, _ := strings.Cut(body, prefix)
	encoded, _, _ := strings.Cut(rest, `"`)
	embedded, err := base64.StdEncoding.DecodeString(html.UnescapeString(encoded))
	if err != nil {
		t.Fatal(err)
	}
	standalone := chartRequest(t, handler, path+".png"+query, 200)
	if standalone.Header().Get("Content-Type") != "image/png" || !bytes.Equal(embedded, standalone.Body.Bytes()) {
		t.Fatalf("%s: embedded and standalone charts differ", path)
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(embedded))
	if err != nil {
		t.Fatal(err)
	}
	if path == "/analysis/difficulty" && cfg.Height < 800 {
		t.Errorf("expected a four-panel PNG, got %dpx", cfg.Height)
	}
	return body
}

func TestAnalysisRoutes(t *testing.T) {
	d := openTestDB(t)
	for h := uint64(0); h < 12; h++ {
		seedBlock(t, d, h)
	}
	_, err := d.Pool.Exec(context.Background(), `UPDATE blocks SET
 difficulty=1000+height*10,pow_algo=CASE WHEN height<=1 THEN 'RXM' ELSE 'C29' END,
 pool_tag='WUF',reward_micro_minotari=CASE WHEN height=0 THEN 0 ELSE 1000001 END`)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := s.Handler()
	const query = "?from=0&to=11&bucket_size=4&pool=Jagtech"
	for _, tc := range []struct{ name, expected string }{
		{"algo-distribution", "<td>2</td><td>0</td><td>2</td><td>0</td>"},
		{"pool-share", "<td>4</td>"},
		{"pool-algo-breakdown", "<td>2</td><td>0</td><td>2</td><td>0</td>"},
		{"block-time", "<td>30.00</td><td>30.00</td>"},
		{"difficulty", "<td>1,005.00</td><td>n/a</td><td>1,025.00</td><td>n/a</td>"},
		{"rewards-by-algo", "<td>n/a</td><td>0.0 XTM</td><td>2.000002 XTM</td>"},
		{"rewards-by-pool", "<td>4.000004 XTM</td>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/analysis/" + tc.name
			page := checkChartPair(t, handler, path, query)
			if !strings.Contains(page, tc.expected) {
				t.Errorf("missing HTML values %q", tc.expected)
			}
			api := chartRequest(t, handler, "/api"+path+query, 200)
			var rows []json.RawMessage
			if err := json.Unmarshal(api.Body.Bytes(), &rows); err != nil || len(rows) != 3 {
				t.Fatalf("JSON rows: %.400s", api.Body.String())
			}
		})
	}
	response := chartRequest(t, handler, "/api/analysis/difficulty?to=0", 200)
	var rows []db.DifficultyBucketRow
	if err := json.Unmarshal(response.Body.Bytes(), &rows); err != nil || len(rows) != 1 || rows[0].RXM == nil || *rows[0].RXM != 1000 || rows[0].C29 != nil || !strings.Contains(response.Body.String(), `"c29":null`) {
		t.Fatalf("genesis difficulty: %s", response.Body.String())
	}
}
