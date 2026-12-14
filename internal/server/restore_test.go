package server

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
)

// Publish realistic fixtures so a successful page always has a checkpoint.
func publishFixture(ctx context.Context, d *db.DB, b db.Block) error {
	return publishChildren(ctx, d, b, nil, nil)
}

func publishChildren(ctx context.Context, d *db.DB, b db.Block, ks []db.Kernel, os []db.Output) error {
	b.KernelCount, b.OutputCount = int32(len(ks)), int32(len(os))
	st, err := d.ChainState(ctx)
	if err != nil {
		return err
	}
	genesis := st.GenesisHash
	if !st.Initialized {
		genesis = "test-genesis"
		if b.Height == 0 {
			genesis = b.Hash
		}
	}
	work := fmt.Sprintf("%016x", max(st.Height, b.Height)+1)
	return d.Publish(ctx, st, []db.IndexedBlock{{Block: b, Kernels: ks, Outputs: os}}, nil, genesis, work)
}

func TestServingAfterPartialRestore(t *testing.T) {
	cases := []struct {
		name, mutate string
		boundary     bool
	}{
		{"dropped checkpoint", "DELETE FROM chain_state", true},
		{"unpublished suffix", "INSERT INTO blocks(height,hash,prev_hash,timestamp,pow_algo) VALUES (13,'orphan','h12',16,'RXM')", true},
		{"unpublished prefix", "INSERT INTO blocks(height,hash,prev_hash,timestamp,pow_algo) VALUES (9,'orphan','h08',16,'RXM')", true},
		{"missing floor", "DELETE FROM blocks WHERE height=10", true},
		{"tip mismatch", "UPDATE blocks SET hash='orphan' WHERE height=12", true},
		{"missing interior", "DELETE FROM blocks WHERE height=11", false},
		{"broken incoming edge", "UPDATE blocks SET prev_hash='orphan' WHERE height=11", false},
		{"broken outgoing edge", "UPDATE blocks SET prev_hash='orphan' WHERE height=12", false},
		{"lost kernel", "DELETE FROM kernels WHERE block_height=11", false},
		{"lost output", "DELETE FROM outputs WHERE block_height=11", false},
		{"shifted kernel", "UPDATE kernels SET kernel_index=1 WHERE block_height=11", false},
		{"shifted output", "UPDATE outputs SET output_index=1 WHERE block_height=11", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := openTestDB(t)
			var rows []db.IndexedBlock
			for i := 10; i <= 12; i++ {
				rows = append(rows, db.IndexedBlock{Block: db.Block{Height: uint64(i), Hash: fmt.Sprintf("h%d", i), PrevHash: fmt.Sprintf("h%d", i-1), PowAlgo: "RXM", KernelCount: 1, OutputCount: 1}, Kernels: []db.Kernel{{}}, Outputs: []db.Output{{OutputType: 1}}})
			}
			ctx := t.Context()
			if err := d.Publish(ctx, db.ChainState{}, rows, nil, "origin", "0a"); err != nil {
				t.Fatal(err)
			}
			s := liveServer(t, d, nil, nil).Handler()
			paths := []string{"/", "/api/blocks", "/blocks/partial?before=12", "/api/blocks/11", "/blocks/11", "/api/blocks?limit=1&before=12"}
			if tc.boundary {
				paths = append(paths, "/api/ready", "/api/analysis/pool-share")
			}
			for _, uri := range paths {
				getRoute(t, s, uri, 200)
			}
			getRoute(t, s, "/api/blocks/9", 404)
			getRoute(t, s, "/blocks/13", 404)
			if _, err := d.Pool.Exec(ctx, tc.mutate); err != nil {
				t.Fatal(err)
			}
			for _, uri := range paths {
				w := getRoute(t, s, uri, 503)
				if uri != "/api/ready" && (w.Header().Get("X-Index-Status") != "unavailable" || w.Header().Get("X-Index-Hash") != "") {
					t.Errorf("%s misleading coverage %v", uri, w.Header())
				}
				if strings.Contains(w.Body.String(), "h11") || strings.Contains(w.Body.String(), "orphan") {
					t.Errorf("%s leaked invalid block", uri)
				}
			}
		})
	}
}

func TestRestoreGapAffectsSummariesAndSearch(t *testing.T) {
	d := openTestDB(t)
	raw, _ := hex.DecodeString(fullSig)
	rows := make([]db.IndexedBlock, 45)
	for i := range rows {
		rows[i].Block = db.Block{Height: uint64(i + 1), Hash: fmt.Sprintf("h%d", i+1), PrevHash: fmt.Sprintf("h%d", i), PowAlgo: "RXM", KernelCount: 1}
		rows[i].Kernels = []db.Kernel{{}}
	}
	rows[8].Kernels[0] = db.Kernel{ExcessSigNonce: raw[:32], ExcessSigSignature: raw[32:]}
	if err := d.Publish(t.Context(), db.ChainState{}, rows, nil, "g", "42"); err != nil {
		t.Fatal(err)
	}
	srv := liveServer(t, d, txsearch.New(d, nil), nil)
	srv.searchRateLimiter = newIPRateLimiter(100, 100)
	s := srv.Handler()
	paths := []string{"/", "/api/analysis/rewards-by-pool?from=0&to=100", "/analysis/pool-share", "/analysis/difficulty.png", "/api/search?q=" + fullSig, "/search?q=" + fullSig}
	for _, uri := range paths {
		getRoute(t, s, uri, 200)
	}
	if _, err := d.Pool.Exec(t.Context(), "DELETE FROM blocks WHERE height=10"); err != nil {
		t.Fatal(err)
	}
	for _, uri := range paths {
		w := getRoute(t, s, uri, 503)
		if w.Header().Get("X-Index-Status") != "unavailable" {
			t.Errorf("gap reported as valid on %s", uri)
		}
	}
	// A disjoint request still has all its input heights.
	getRoute(t, s, "/api/analysis/pool-share?from=31&to=40", 200)
	getRoute(t, s, "/api/blocks?limit=10", 200)
}
