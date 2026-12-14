package server

import (
	"bytes"
	"context"
	"log"
	"net/http"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// indexReply holds one bounded page, block or chart until PostgreSQL has
// released its snapshot. These endpoints do not stream. A slow HTTP client
// must never occupy a database connection or prevent vacuum from advancing.
type indexReply struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (r *indexReply) Header() http.Header { return r.header }
func (r *indexReply) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
}
func (r *indexReply) Write(b []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.body.Write(b)
}

// indexed is opt-in. Only database-only handlers may run inside the
// snapshot. Routes with live data use loadIndex around their SQL work.
func (s *Server) indexed(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.DB == nil {
			unavailable(w, r)
			return
		}
		reply := &indexReply{header: make(http.Header)}
		st, err := s.loadIndex(r.Context(), func(ctx context.Context, st db.ChainState) error {
			setCoverage(reply, st)
			next(reply, r.WithContext(context.WithValue(ctx, stateKey{}, st)))
			return nil
		})
		if err != nil {
			if st.Quarantined {
				setCoverage(w, st)
			}
			unavailable(w, r)
			return
		}
		for name, values := range reply.header {
			w.Header()[name] = values
		}
		if reply.code != 0 {
			w.WriteHeader(reply.code)
		}
		if _, err := reply.body.WriteTo(w); err != nil {
			log.Printf("server: write indexed response: %v", err)
		}
	}
}
