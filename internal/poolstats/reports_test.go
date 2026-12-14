package poolstats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func fixtureClient(t *testing.T, path, body string) *HTTPClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.RequestURI() != path || r.Header.Get("Cache-Control") != "no-cache" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return NewHTTPClient(srv.URL, nil)
}

// Synthetic values use field types from the aggregate backend. Network
// reports use unquoted numbers with seconds and a millisecond expiry.
func networkReport(expires int64) string {
	return fmt.Sprintf(`{"height":408070,"difficulty":18446744073709551615,"hash":"%s","value":9747513192,"ts":1700000000,"expiry":%d}`, strings.Repeat("AB", 32), expires)
}

func TestPoolNetworkReport(t *testing.T) {
	expiry := time.Now().Add(time.Minute).UnixMilli()
	got, err := fixtureClient(t, "/api/network/stats", networkReport(expiry)).GetNetworkStats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Timestamp.Unix() != 1700000000 || got.ExpiresAt.UnixMilli() != expiry || got.Height != 408070 || got.Hash != strings.Repeat("ab", 32) || got.Difficulty != math.MaxUint64 || got.Value != 9747513192 {
		t.Fatalf("network %+v", got)
	}
	raw, err := json.Marshal(got)
	if err != nil || !strings.Contains(string(raw), `"difficulty":"18446744073709551615"`) {
		t.Fatalf("lost precision: %s, %v", raw, err)
	}
}

func TestPoolNetworkHeaderClockIndependentOfDelivery(t *testing.T) {
	now := time.Now()
	body := networkReport(now.Add(30 * time.Second).UnixMilli())
	h := now.Add(8 * time.Minute).Unix()
	body = strings.Replace(body, "1700000000", strconv.FormatInt(h, 10), 1)
	got, err := fixtureClient(t, "/api/network/stats", body).GetNetworkStats(t.Context())
	if err != nil || got.Timestamp.Unix() != h {
		t.Fatalf("legitimate future header rejected: got %+v, err %v", got, err)
	}
}

func TestPoolNetworkRejectInvalid(t *testing.T) {
	now := time.Now()
	valid := networkReport(now.Add(time.Minute).UnixMilli())
	edit := func(old, next string) string { return strings.Replace(valid, old, next, 1) }
	for name, body := range map[string]string{
		"null": "null", "malformed": "{", "extra document": valid + "{}",
		"bad hash": edit("AB", "gg"), "missing value": edit(`"value":9747513192,`, ""),
		"negative": edit("9747513192", "-1"), "null difficulty": edit("18446744073709551615", "null"),
		"overflow":    edit("18446744073709551615", "18446744073709551616"),
		"null height": edit("408070", "null"), "wrong ts units": edit("1700000000", "1700000000000"),
		"wrong expiry units": networkReport(now.Add(time.Minute).Unix()),
		"expired":            networkReport(now.Add(-time.Second).UnixMilli()),
		"far future":         networkReport(now.Add(24 * time.Hour).UnixMilli()),
		"header outside FTL": edit("1700000000", strconv.FormatInt(now.Add(10*time.Minute).Unix(), 10)),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := fixtureClient(t, "/api/network/stats", body).GetNetworkStats(t.Context()); err == nil {
				t.Fatal("invalid network report accepted")
			}
		})
	}
}

func historyRow(height int, ts int64, id int) string {
	return fmt.Sprintf(`{"ts":"%d","hash":"%064x","diff":"18446744073709551615","shares":"0","height":%d,"valid":false,"unlocked":true,"pool_type":"pplns","value":"9753436669","finder":"PRIVATE_MARKER","worker":"PRIVATE_MARKER"}`, ts, id, height)
}

func TestRecentBlocksOrderingAndPrecision(t *testing.T) {
	rows := []string{historyRow(22, 1700000000123, 2), historyRow(21, 1700000000123, 3), historyRow(22, 1700000000123, 1), historyRow(23, 1700000000456, 4)}
	got, err := fixtureClient(t, "/api/pool/blocks", "["+strings.Join(rows, ",")+"]").GetRecentBlocks(t.Context())
	if err != nil || len(got) != 4 {
		t.Fatalf("blocks %v %v", got, err)
	}
	for i, id := range []int{4, 1, 2, 3} {
		if got[i].Hash != fmt.Sprintf("%064x", id) {
			t.Fatalf("unexpected order: %+v", got)
		}
	}
	if got[0].Timestamp.UnixMilli() != 1700000000456 || got[0].Difficulty != math.MaxUint64 || got[0].Valid || !got[0].Unlocked || got[0].Shares != 0 {
		t.Fatalf("block %+v", got[0])
	}
	out, err := json.Marshal(got)
	if err != nil || strings.Contains(string(out), "PRIVATE_MARKER") || strings.Contains(string(out), "finder") || !strings.Contains(string(out), `"shares":"0"`) {
		t.Fatalf("bad export: %s, %v", out, err)
	}
	empty, err := fixtureClient(t, "/api/pool/blocks", "[]").GetRecentBlocks(t.Context())
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatal("valid empty report lost")
	}
}

func TestRecentBlocksPageSize(t *testing.T) {
	var rows []string
	for i := 1; i <= MaxRecentBlocks+1; i++ {
		rows = append(rows, historyRow(i, 1700000000123, i))
	}
	page := func(n int) string { return "[" + strings.Join(rows[:n], ",") + "]" }
	got, err := fixtureClient(t, "/api/pool/blocks", page(MaxRecentBlocks)).GetRecentBlocks(t.Context())
	if err != nil || len(got) != MaxRecentBlocks {
		t.Fatalf("full page rejected: n=%d err=%v", len(got), err)
	}
	if got, err := fixtureClient(t, "/api/pool/blocks", page(MaxRecentBlocks+1)).GetRecentBlocks(t.Context()); got != nil || err == nil {
		t.Fatal("excessive page size accepted")
	}
}

func TestRecentBlocksRejectInvalid(t *testing.T) {
	v := historyRow(1, 1700000000123, 1)
	first := historyRow(2, 1700000000124, 2)
	edit := func(old, next string) string { return "[" + first + "," + strings.Replace(v, old, next, 1) + "]" }
	for name, body := range map[string]string{
		"null": "null", "wrong type": "{}", "missing row": "[null]", "oversized": strings.Repeat(" ", maxStatsBytes) + "[]",
		"null shares":  edit(`"shares":"0"`, `"shares":null`),
		"missing bool": edit(`"valid":false,`, ""), "missing hash": edit(fmt.Sprintf("%064x", 1), "abcd"),
		"duplicate hash": edit(fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2)),
		"wrong units":    edit("1700000000123", "1700000000"),
		"future":         edit("1700000000123", strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)),
		"negative":       edit("9753436669", "-1"), "fraction": edit("9753436669", "1.25"),
		"overflow":         edit("18446744073709551615", "18446744073709551616"),
		"unsupported mode": edit("pplns", "PRIVATE_MARKER"), "unquoted amount": edit(`"9753436669"`, "9753436669"),
		"many small objects": "[" + strings.Repeat("{},", 100_000) + "{}]",
	} {
		t.Run(name, func(t *testing.T) {
			got, err := fixtureClient(t, "/api/pool/blocks", body).GetRecentBlocks(t.Context())
			if err == nil || got != nil || strings.Contains(err.Error(), "PRIVATE_MARKER") {
				t.Fatalf("partial result %v, %v", got, err)
			}
		})
	}
}

func TestPoolReportTransportBounds(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/pool/blocks" {
			t.Errorf("unexpected redirect to %s", r.URL)
			return
		}
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	defer srv.Close()
	c := NewHTTPClient(srv.URL, nil)
	if _, err := c.GetRecentBlocks(t.Context()); err == nil {
		t.Fatal("redirect accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.GetRecentBlocks(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	for range cap(c.slots) {
		c.slots <- struct{}{}
	}
	if _, err := c.GetRecentBlocks(t.Context()); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("overloaded: %v", err)
	}
}
