package server

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

type waitingPeer struct {
	tari.UnimplementedBaseNodeServer
	entered chan struct{}
	release chan struct{}
}

func (p *waitingPeer) wait(ctx context.Context) error {
	select {
	case p.entered <- struct{}{}:
	default:
	}
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *waitingPeer) SearchKernels(_ *tari.SearchKernelsRequest, stream tari.BaseNode_SearchKernelsServer) error {
	return p.wait(stream.Context())
}

func (p *waitingPeer) GetMempoolStats(ctx context.Context, _ *tari.Empty) (*tari.MempoolStatsResponse, error) {
	return &tari.MempoolStatsResponse{}, p.wait(ctx)
}

// Pin the pool to a single connection. A blocked RPC must leave it free
// for a new reader or writer. A completed lookup must honor a newer index.
func TestRPCDoesNotReserveSQLSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		quarantine bool
	}{
		{"mined during lookup", "/api/search?q=" + fullSig, false},
		{"quarantined during lookup", "/api/search?q=" + fullSig, true},
		{"HTML quarantine", "/search?q=" + fullSig, true},
		{"homepage mempool panel", "/", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := openTestDB(t)
			cfg := base.Pool.Config()
			cfg.MaxConns = 1
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			d := &db.DB{Pool: pool}
			p := &waitingPeer{entered: make(chan struct{}, 1), release: make(chan struct{})}
			s := liveServer(t, d, nil, p)
			s.searchRateLimiter = newIPRateLimiter(0, 1)
			h := s.Handler()
			result := httptest.NewRecorder()
			done := make(chan struct{})
			go func() {
				defer close(done)
				h.ServeHTTP(result, httptest.NewRequest("GET", tc.path, nil))
			}()
			defer func() {
				select {
				case <-p.release:
				default:
					close(p.release)
				}
				<-done
			}()
			select {
			case <-p.entered:
			case <-time.After(4 * time.Second):
				t.Fatal("RPC did not start")
			}
			if n := pool.Stat().AcquiredConns(); n != 0 {
				t.Fatalf("slow RPC occupies %d database connections", n)
			}
			if tc.path != "/" {
				getRoute(t, h, "/api/blocks", 200)
				// Even an exhausted SQL pool must not delay a rate-limit decision.
				conn, err := pool.Acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				req := httptest.NewRequest("GET", "/api/search?q="+fullSig, nil)
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req.WithContext(ctx))
				conn.Release()
				if rec.Code != 429 {
					t.Fatalf("expected rate limit before SQL, got %d", rec.Code)
				}
				if tc.quarantine {
					err = d.Quarantine(t.Context(), db.ChainState{}, "test branch disagreement")
				} else {
					raw, _ := hex.DecodeString(fullSig)
					row := db.IndexedBlock{Block: db.Block{Hash: "root", PowAlgo: "RXM", KernelCount: 1}, Kernels: []db.Kernel{{ExcessSigNonce: raw[:32], ExcessSigSignature: raw[32:]}}}
					err = d.Publish(t.Context(), db.ChainState{}, []db.IndexedBlock{row}, nil, "root", "01")
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			close(p.release)
			<-done
			if tc.quarantine {
				if result.Code != 503 || result.Header().Get("X-Index-Status") != "quarantined" {
					t.Fatalf("stale result escaped during quarantine: status %d", result.Code)
				}
			} else if tc.path != "/" {
				var got apiSearchResult
				if err := json.Unmarshal(result.Body.Bytes(), &got); err != nil {
					t.Fatal(err)
				}
				if !got.Found || got.BlockURL != "/api/blocks/0" || result.Header().Get("X-Index-Hash") != "root" {
					t.Fatalf("new indexed result or coverage missing: %s", result.Body)
				}
			} else if result.Code != 200 {
				t.Fatalf("homepage status %d", result.Code)
			}
		})
	}
}

func TestUnavailableSnapshotDoesNotReportEmptyCoverage(t *testing.T) {
	base := openTestDB(t)
	pool, err := pgxpool.NewWithConfig(t.Context(), base.Pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	d := &db.DB{Pool: pool}
	pool.Close()
	s := liveServer(t, d, nil, &waitingPeer{})
	h := s.Handler()
	for _, path := range []string{"/", "/api/blocks", "/api/search?q=" + fullSig, "/search?q=" + fullSig} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != 503 || rec.Header().Get("X-Index-Status") != "unavailable" || rec.Header().Get("X-Index-Hash") != "" {
			t.Errorf("unavailable SQL on %.16s: got %d status %q, hash %q", path, rec.Code, rec.Header().Get("X-Index-Status"), rec.Header().Get("X-Index-Hash"))
		}
	}
}

type slowResponse struct {
	*httptest.ResponseRecorder
	entered, release chan struct{}
}

func (w *slowResponse) Write(b []byte) (int, error) {
	select {
	case <-w.entered:
	default:
		close(w.entered)
	}
	<-w.release
	return w.ResponseRecorder.Write(b)
}

// Once the handler starts writing to a client, a blocked socket must not
// occupy the last database connection. Cover HTML, JSON and binary reports.
func TestSlowResponseReleasesSnapshot(t *testing.T) {
	base := openTestDB(t)
	seedBlock(t, base, 17)
	cfg := base.Pool.Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	d := &db.DB{Pool: pool}
	h := liveServer(t, d, nil, nil).Handler()
	for _, path := range []string{"/api/blocks", "/blocks/17", "/analysis/difficulty", "/analysis/difficulty.png"} {
		t.Run(path, func(t *testing.T) {
			w := &slowResponse{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
			done := make(chan struct{})
			go func() { defer close(done); h.ServeHTTP(w, httptest.NewRequest("GET", path, nil)) }()
			defer func() { close(w.release); <-done }()
			select {
			case <-w.entered:
			case <-done:
				t.Fatal("request returned without writing a body")
			case <-time.After(4 * time.Second):
				t.Fatal("request never reached client")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			if err := pool.Ping(ctx); err != nil {
				t.Fatalf("client holds a database connection: %v", err)
			}
		})
	}
}
