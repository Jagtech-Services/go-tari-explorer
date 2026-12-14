package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestErrorPageNegotiation(t *testing.T) {
	for _, tc := range []struct {
		accept, path       string
		fragment, wantHTML bool
	}{
		{"text/html,application/xhtml+xml,*/*;q=0.8", "/blocks/10", false, true},
		{"text/html;q=.9", "/search", false, true},
		{"text/html;q=0,*/*", "/search", false, false},
		{"*/*", "/", false, false},
		{"text/html", "/blocks/partial", true, false},
		{"text/html", "/analysis/difficulty.png", false, false},
	} {
		r := httptest.NewRequest("GET", tc.path, nil)
		r.Header.Set("Accept", tc.accept)
		if tc.fragment {
			r.Header.Set("HX-Request", "true")
		}
		w := httptest.NewRecorder()
		pageError(w, r, "invalid <identifier>", 400)
		if w.Code != 400 || w.Header().Get("Vary") != "Accept" || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("missing error headers %v", w.Header())
		}
		body := w.Body.String()
		if tc.wantHTML {
			if !strings.Contains(body, `name="viewport"`) || !strings.Contains(body, "invalid &lt;identifier&gt;") || !strings.Contains(body, `href="/"`) || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") {
				t.Errorf("invalid HTML error %s", tc.path)
			}
		} else if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
			t.Errorf("%s expected plain text", tc.path)
		}
	}
}

func TestNavigationErrorsKeepStatusAndJSON(t *testing.T) {
	d := openTestDB(t)
	s := liveServer(t, d, nil, nil)
	s.searchRateLimiter = newIPRateLimiter(0, 1)
	handler := s.Handler()
	for _, tc := range []struct {
		path   string
		status int
		api    bool
	}{
		{"/blocks/abc", 400, false},
		{"/blocks/1234", 404, false},
		{"/missing-page", 404, false},
		{"/analysis/difficulty?bucket_size=0", 400, false},
		{"/api/blocks/abc", 400, true},
		{"/api/unknown", 404, true},
		{"/?before=x", 400, false},
		{"/", 200, false}, // Only a live page spends the one token.
		{"/search", 429, false},
		{"/api/search", 429, true},
	} {
		r := httptest.NewRequest(http.MethodGet, tc.path, nil)
		r.Header.Set("Accept", "text/html, */*;q=0.8")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.status || tc.status == 429 && w.Header().Get("Retry-After") != "1" {
			t.Fatalf("%s status %d, headers %v", tc.path, w.Code, w.Header())
		}
		if tc.api {
			if !json.Valid(w.Body.Bytes()) {
				t.Errorf("%s invalid JSON", tc.path)
			}
		} else if !strings.Contains(w.Body.String(), `name="viewport"`) {
			t.Errorf("missing viewport on %s", tc.path)
		}
	}
}
