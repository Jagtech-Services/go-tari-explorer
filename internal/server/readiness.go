package server

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

const maxVerificationAge = 90 * time.Second

type stateKey struct{}

func requestState(r *http.Request) db.ChainState {
	v, _ := r.Context().Value(stateKey{}).(db.ChainState)
	return v
}
func indexStatus(st db.ChainState) string {
	switch {
	case st.Quarantined:
		return "quarantined"
	case !st.Initialized:
		return "empty"
	case st.Work == "" || st.VerifiedAt == nil:
		return "syncing"
	case time.Since(*st.VerifiedAt) > maxVerificationAge || time.Until(*st.VerifiedAt) > 5*time.Second:
		return "stale"
	default:
		return "verified"
	}
}

func unavailable(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeJSONError(w, 503, "index unavailable")
		return
	}
	http.Error(w, "Index unavailable. Please try again later.", 503)
}

func (s *Server) withCoverage(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/health", "/api/ready", "/metrics", "/api/spec", "/api/docs", "/api/tip-info", "/api/pool-stats", "/pool-stats", "/mempool", "/tx-state", "/mempool/history", "/mempool/history.png":
			next.ServeHTTP(w, r)
			return
		}
		if s.DB == nil {
			next.ServeHTTP(w, r)
			return
		}
		served := false
		err := s.DB.ReadSnapshot(r.Context(), func(ctx context.Context) error {
			st, err := s.DB.ChainState(ctx)
			if err != nil {
				return err
			}
			w.Header().Set("X-Index-Status", indexStatus(st))
			if st.Initialized {
				w.Header().Set("X-Index-Start", strconv.FormatUint(st.Start, 10))
				w.Header().Set("X-Index-Height", strconv.FormatUint(st.Height, 10))
				w.Header().Set("X-Index-Revision", strconv.FormatUint(st.Revision, 10))
				w.Header().Set("X-Index-Hash", st.Hash)
			}
			served = true
			if st.Quarantined {
				unavailable(w, r)
				return nil
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, stateKey{}, st)))
			return nil
		})
		if err != nil && !served {
			unavailable(w, r)
		}
	})
}

func (s *Server) status(ctx context.Context) (db.ChainState, string) {
	var st db.ChainState
	if s.DB == nil {
		return st, "unavailable"
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if s.DB.CheckSchema(ctx) != nil {
		return st, "unavailable"
	}
	err := s.DB.ReadSnapshot(ctx, func(ctx context.Context) error {
		var err error
		st, err = s.DB.ChainState(ctx)
		if err != nil || !st.Initialized {
			return err
		}
		tip, err := s.DB.GetBlock(ctx, st.Height)
		if err != nil {
			return err
		}
		if tip.Hash != st.Hash {
			return db.ErrStaleChain
		}
		return nil
	})
	if err != nil {
		return st, "unavailable"
	}
	return st, indexStatus(st)
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	st, status := s.status(r.Context())
	code := http.StatusServiceUnavailable
	if status == "verified" {
		code = http.StatusOK
	}
	st.Reason = ""
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, code, map[string]any{"status": status, "index": st})
}
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	st, status := s.status(r.Context())
	ready, quarantined, verified := 0, 0, int64(0)
	if status == "verified" {
		ready = 1
	}
	if st.Quarantined {
		quarantined = 1
	}
	if st.VerifiedAt != nil {
		verified = st.VerifiedAt.Unix()
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "explorer_ready %d\nexplorer_quarantined %d\nexplorer_index_start %d\nexplorer_index_height %d\nexplorer_index_revision %d\nexplorer_last_verified_seconds %d\n", ready, quarantined, st.Start, st.Height, st.Revision, verified)
}
