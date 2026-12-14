package server

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// All three pagination routes interpret a cursor exactly once. Query() alone
// discards invalid escapes and silently picks the first repeated value.
func blockCursor(r *http.Request) (int64, url.Values, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return 0, nil, err
	}
	switch len(q["before"]) {
	case 0:
		return math.MaxInt64, q, nil
	case 1:
		h, err := strconv.ParseUint(q.Get("before"), 10, 63)
		return int64(h), q, err
	default:
		return 0, nil, strconv.ErrSyntax
	}
}

// before is exclusive. Verify the window implied by coverage, not just
// the rows returned. A missing height must not silently shift pagination.
func (s *Server) listedBlocks(ctx context.Context, st db.ChainState, before int64, limit int) ([]db.Block, error) {
	if !st.Initialized || before <= 0 || uint64(before) <= st.Start {
		return nil, nil
	}
	end := min(uint64(before), st.Height+1)
	size := min(end-st.Start, uint64(limit))
	if err := s.DB.CheckBlockSpan(ctx, st, end-size, end-1); err != nil {
		return nil, err
	}
	return s.DB.ListBlocks(ctx, before, limit)
}
func (s *Server) indexedDetail(r *http.Request, height uint64) (db.IndexedBlock, error) {
	st := requestState(r)
	if !st.Initialized || height < st.Start || height > st.Height {
		return db.IndexedBlock{}, pgx.ErrNoRows
	}
	if err := s.DB.CheckBlockSpan(r.Context(), st, height, height); err != nil {
		return db.IndexedBlock{}, err
	}
	return s.DB.BlockDetail(r.Context(), height)
}
