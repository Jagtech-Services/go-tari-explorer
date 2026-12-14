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
	// A connection or checkpoint read failure cannot establish an empty index.
	if w.Header().Get("X-Index-Status") != "quarantined" {
		for _, key := range []string{"Start", "Height", "Hash", "Revision"} {
			w.Header().Del("X-Index-" + key)
		}
		w.Header().Set("X-Index-Status", "unavailable")
	}
	if r.URL.Path == "/blocks/partial" && r.Header.Get("HX-Request") == "true" {
		// An old open page must show the outage instead of keeping stale rows.
		w.Header().Set("HX-Refresh", "true")
	}
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeJSONError(w, 503, "index unavailable")
		return
	}
	pageError(w, r, "Index unavailable. Please try again later.", 503)
}

// A verification can expire during a range scan or live lookup. Preserve
// the status already attached to this snapshot in every rendered view.
type coverageView struct {
	Index       db.ChainState
	IndexStatus string
}

func responseCoverage(w http.ResponseWriter, st db.ChainState) coverageView {
	return coverageView{Index: st, IndexStatus: w.Header().Get("X-Index-Status")}
}

func setCoverage(w http.ResponseWriter, st db.ChainState) {
	w.Header().Set("X-Index-Status", indexStatus(st))
	if st.Initialized {
		w.Header().Set("X-Index-Start", strconv.FormatUint(st.Start, 10))
		w.Header().Set("X-Index-Height", strconv.FormatUint(st.Height, 10))
		w.Header().Set("X-Index-Revision", strconv.FormatUint(st.Revision, 10))
		w.Header().Set("X-Index-Hash", st.Hash)
	}
}

// loadIndex takes one snapshot of the checkpoint and all associated reads.
// Never call a peer or write to the HTTP client inside the callback.
func (s *Server) loadIndex(ctx context.Context, read func(context.Context, db.ChainState) error) (st db.ChainState, err error) {
	if s.DB == nil {
		return st, read(ctx, st)
	}
	err = s.DB.ReadSnapshot(ctx, func(ctx context.Context) error {
		var e error
		st, e = s.DB.ServingState(ctx)
		if e != nil {
			return e
		}
		if st.Quarantined {
			return db.ErrStaleChain
		}
		return read(ctx, st)
	})
	return st, err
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
	st, err := s.DB.ServingState(ctx)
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

func binaryGauge(value bool) int {
	if value {
		return 1
	}
	return 0
}

func gauge(w http.ResponseWriter, name, help string, value any) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %v\n", name, help, name, name, value)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	st, status := s.status(r.Context())
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	gauge(w, "explorer_ready", "Index meets the same readiness checks as /api/ready.", binaryGauge(status == "verified"))
	ok := status != "unavailable"
	gauge(w, "explorer_index_check_success", "Schema, checkpoint read and any required tip check succeeded.", binaryGauge(ok))
	if ok || st.Quarantined {
		gauge(w, "explorer_quarantined", "Checkpoint is in quarantine.", binaryGauge(st.Quarantined))
	}
	if ok {
		gauge(w, "explorer_index_initialized", "Index has a published checkpoint.", binaryGauge(st.Initialized))
		gauge(w, "explorer_index_revision", "Checkpoint revision.", st.Revision)
		gauge(w, "explorer_verification_present", "Checkpoint has a verification timestamp.", binaryGauge(st.VerifiedAt != nil))
		if st.Initialized {
			gauge(w, "explorer_index_start", "First covered block height.", st.Start)
			gauge(w, "explorer_index_height", "Indexed tip height.", st.Height)
		}
		if st.VerifiedAt != nil {
			gauge(w, "explorer_last_verified_seconds", "Unix time of the last successful index verification.", st.VerifiedAt.Unix())
		}
	}
	s.pollerMetrics(w, r.Context())
}

// Optional pollers have separate query budgets. A failed lookup must not
// erase another poller's observation or change index readiness. Difficulty
// snapshots only change on new data and cannot serve as a heartbeat.
func (s *Server) pollerMetrics(w http.ResponseWriter, ctx context.Context) {
	type observation struct {
		poller, algo string
		at           *time.Time
	}
	var samples []observation
	var mempoolOK, templateOK bool
	if s.DB != nil {
		query, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		observed, err := s.DB.MempoolObservation(query)
		cancel()
		if err == nil {
			mempoolOK = true
			samples = append(samples, observation{"mempool", "all", observed})
		}
		query, cancel = context.WithTimeout(ctx, 500*time.Millisecond)
		templates, err := s.DB.TemplateObservations(query)
		cancel()
		if err == nil {
			templateOK = true
			for _, t := range templates {
				samples = append(samples, observation{"template", t.Algo, t.RecordedAt})
			}
		}
	}
	fmt.Fprintln(w, "# HELP explorer_poller_query_success Latest observation query succeeded.")
	fmt.Fprintln(w, "# TYPE explorer_poller_query_success gauge")
	fmt.Fprintf(w, "explorer_poller_query_success{poller=\"mempool\"} %d\n", binaryGauge(mempoolOK))
	fmt.Fprintf(w, "explorer_poller_query_success{poller=\"template\"} %d\n", binaryGauge(templateOK))
	fmt.Fprintln(w, "# HELP explorer_poller_sample_present A stored sample exists for this feed and current template parent if applicable.")
	fmt.Fprintln(w, "# TYPE explorer_poller_sample_present gauge")
	for _, sample := range samples {
		fmt.Fprintf(w, "explorer_poller_sample_present{poller=%q,algo=%q} %d\n", sample.poller, sample.algo, binaryGauge(sample.at != nil))
	}
	fmt.Fprintln(w, "# HELP explorer_poller_last_sample_seconds Unix time of the stored sample.")
	fmt.Fprintln(w, "# TYPE explorer_poller_last_sample_seconds gauge")
	for _, sample := range samples {
		if sample.at != nil {
			fmt.Fprintf(w, "explorer_poller_last_sample_seconds{poller=%q,algo=%q} %d\n", sample.poller, sample.algo, sample.at.Unix())
		}
	}
}
