package server

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// Replacing a suffix between two clicks must never append new rows to an
// obsolete branch. Historical navigation also needs to survive a failing node.
func TestBlockPageIsOneSnapshot(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	hash := func(h int) string { return fmt.Sprintf("%064x", h+1) }
	var blocks []db.IndexedBlock
	for i := 0; i < 80; i++ {
		b := db.Block{Height: uint64(i), Hash: hash(i), PowAlgo: "RXM"}
		if i > 0 {
			b.PrevHash = hash(i - 1)
		}
		blocks = append(blocks, db.IndexedBlock{Block: b})
	}
	if err := d.Publish(ctx, db.ChainState{}, blocks, nil, hash(0), "01"); err != nil {
		t.Fatal(err)
	}
	s := liveServer(t, d, nil, nil)
	s.searchRateLimiter = newIPRateLimiter(0, 1)
	handler := s.Handler()
	first := getRoute(t, handler, "/", 200).Body.String()
	if strings.Contains(first, "hx-get") || strings.Contains(first, "htmx.org") || !strings.Contains(first, `href="/?before=55" rel="next"`) || !strings.Contains(first, hash(79)) {
		t.Fatal("first page must navigate to the next index snapshot")
	}
	// The live route is out of tokens, historical pages are index-only.
	getRoute(t, handler, "/", 429)
	state, err := d.ChainState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replaced := uint64(50)
	for i := 50; i < 80; i++ {
		blocks[i].Block.Hash = hash(i + 100)
		blocks[i].Block.PrevHash = blocks[i-1].Block.Hash
	}
	if err := d.Publish(ctx, state, blocks[50:], &replaced, hash(0), "02"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE chain_state SET verified_at=now()-interval '10 minutes'"); err != nil {
		t.Fatal(err)
	}
	r := getRoute(t, handler, "/?before=55", 200)
	body := r.Body.String()
	for _, part := range []string{hash(154), hash(150), hash(49), hash(30), `href="/?before=30" rel="next"`, `href="/" rel="prev"`, "· stale ·"} {
		if !strings.Contains(body, part) {
			t.Errorf("next page missing %q", part)
		}
	}
	for _, part := range []string{hash(79), hash(54), hash(29), "At a Glance", "Next template target", "Mempool statistics", "hx-get"} {
		if strings.Contains(body, part) {
			t.Errorf("leaked %q", part)
		}
	}
	if r.Header().Get("X-Index-Hash") != hash(179) || r.Header().Get("X-Index-Status") != "stale" {
		t.Error("wrong snapshot")
	}
	end := getRoute(t, handler, "/?before=5", 200).Body.String()
	if strings.Contains(end, `rel="next"`) || !strings.Contains(end, `href="/?before=30" rel="prev"`) || !strings.Contains(end, hash(0)) {
		t.Error("invalid final-page navigation")
	}
	if b := getRoute(t, handler, "/?before=0", 200).Body.String(); !strings.Contains(b, "No indexed blocks") {
		t.Error("missing empty state")
	}
	if b := getRoute(t, handler, "/blocks/partial?before=55", 200).Body.String(); strings.Contains(b, "<html") || !strings.Contains(b, hash(154)) {
		t.Error("ordinary row endpoint")
	}
	legacy := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/blocks/partial?before=55", nil)
		req.Header.Set("HX-Request", "true")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	if rec := legacy(); rec.Header().Get("HX-Redirect") != "/?before=55" || rec.Body.Len() != 0 {
		t.Error("legacy request could append rows")
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE chain_state SET quarantine_reason='fork'"); err != nil {
		t.Fatal(err)
	}
	getRoute(t, handler, "/?before=55", 503)
	if rec := legacy(); rec.Code != 503 || rec.Header().Get("HX-Refresh") != "true" {
		t.Error("quarantine must be visible to an open legacy page")
	}
}

func TestMalformedCursorCannotSelectAnotherPage(t *testing.T) {
	d := openTestDB(t)
	seedBlock(t, d, 14)
	s := liveServer(t, d, nil, nil)
	s.searchRateLimiter = newIPRateLimiter(100, 100)
	h := s.Handler()
	for _, path := range []string{"/", "/blocks/partial", "/api/blocks"} {
		for _, query := range []string{"before=", "before=-1", "before=7&before=8", "before=%ZZ", "before=9223372036854775808"} {
			getRoute(t, h, path+"?"+query, 400)
		}
		getRoute(t, h, path+"?before=0", 200)
	}
	for _, query := range []string{"limit=", "limit=1&limit=25", "limit=%ZZ"} {
		liveJSON(t, h, "/api/blocks?"+query, 400)
	}
}
