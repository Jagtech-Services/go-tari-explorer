package nodeclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type historyPeer struct {
	fakeBaseNodeServer
	pruned bool
	hit    bool
	fail   bool
	reads  atomic.Int32
}

func (p *historyPeer) GetTipInfo(ctx context.Context, req *tg.Empty) (*tg.TipInfoResponse, error) {
	tip, err := p.fakeBaseNodeServer.GetTipInfo(ctx, req)
	if err == nil && p.pruned {
		tip.Metadata.PrunedHeight = 20
	}
	return tip, err
}

func (p *historyPeer) search(send func() error) error {
	p.reads.Add(1)
	if p.hit {
		if err := send(); err != nil {
			return err
		}
	}
	if p.fail {
		return status.Error(codes.Unavailable, "interrupted stream")
	}
	return nil
}

func (p *historyPeer) SearchKernels(_ *tg.SearchKernelsRequest, s tg.BaseNode_SearchKernelsServer) error {
	return p.search(func() error { return s.Send(&tg.HistoricalBlock{}) })
}
func (p *historyPeer) SearchUtxos(_ *tg.SearchUtxosRequest, s tg.BaseNode_SearchUtxosServer) error {
	return p.search(func() error { return s.Send(&tg.HistoricalBlock{}) })
}
func (p *historyPeer) SearchPaymentReferences(r *tg.SearchPaymentReferencesRequest, s tg.BaseNode_SearchPaymentReferencesServer) error {
	return p.search(func() error {
		return s.Send(&tg.PaymentReferenceResponse{PaymentReferenceHex: r.PaymentReferenceHex[0]})
	})
}

func historyClient(t *testing.T, peers ...*historyPeer) *Client {
	t.Helper()
	t.Setenv("TARI_EXPLORER_NETWORK", "0")
	t.Setenv("TARI_EXPLORER_GENESIS_HASH", strings.Repeat("01", 32))
	t.Setenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET", "")
	listeners := make(map[string]*bufconn.Listener)
	var hosts []string
	for i, p := range peers {
		name := fmt.Sprintf("history-%d", i)
		l := bufconn.Listen(1 << 20)
		listeners[name] = l
		hosts = append(hosts, "passthrough:///"+name)
		s := grpc.NewServer()
		tg.RegisterBaseNodeServer(s, p)
		go func() { _ = s.Serve(l) }()
		t.Cleanup(func() { s.Stop(); _ = l.Close() })
	}
	c, err := NewConfigured(hosts, grpc.WithContextDialer(func(ctx context.Context, host string) (net.Conn, error) {
		return listeners[host].DialContext(ctx)
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestHistoricalSearchPrunedMiss(t *testing.T) {
	for _, method := range []string{"kernel", "utxo", "payref"} {
		t.Run(method, func(t *testing.T) {
			first, archive := &historyPeer{pruned: true}, &historyPeer{hit: true}
			c := historyClient(t, first, archive)
			// An ordinary RPC can cache the pruned node first.
			if _, err := c.GetMempoolStats(t.Context()); err != nil {
				t.Fatal(err)
			}
			if archive.checks.Load() != 0 {
				t.Fatal("pruning changed non-historical failover")
			}
			// A clean archive response becomes the preferred host.
			for range 2 {
				var n int
				var err error
				switch method {
				case "kernel":
					rows, e := c.SearchKernels(t.Context(), []*tg.Signature{{}})
					n, err = len(rows), e
				case "utxo":
					rows, e := c.SearchUtxos(t.Context(), [][]byte{make([]byte, 32)})
					n, err = len(rows), e
				case "payref":
					rows, e := c.SearchPaymentReferences(t.Context(), []string{strings.Repeat("31", 32)})
					n, err = len(rows), e
				}
				if err != nil || n != 1 {
					t.Fatalf("rows=%d err=%v", n, err)
				}
			}
			if first.reads.Load() != 1 || archive.reads.Load() != 2 || first.checks.Load() != 1 || archive.checks.Load() != 1 {
				t.Fatalf("reads=%d,%d probes=%d,%d", first.reads.Load(), archive.reads.Load(), first.checks.Load(), archive.checks.Load())
			}
		})
	}
}

func TestHistoricalSearchOutcomes(t *testing.T) {
	// Rows here test transport behavior. txsearch separately validates their contents.
	for _, tc := range []struct {
		name  string
		peers []*historyPeer
		reads []int32
		hits  int
		fail  bool
	}{
		{"one pruned", []*historyPeer{{pruned: true}}, []int32{1}, 0, false},
		{"only pruned misses", []*historyPeer{{pruned: true}, {pruned: true}}, []int32{1, 1}, 0, false},
		{"pruned hit", []*historyPeer{{pruned: true, hit: true}, {}}, []int32{1, 0}, 1, false},
		{"archive miss", []*historyPeer{{}, {pruned: true, hit: true}}, []int32{1, 0}, 0, false},
		{"archive miss after failure", []*historyPeer{{hit: true, fail: true}, {}}, []int32{1, 1}, 0, false},
		{"failure after pruned miss", []*historyPeer{{pruned: true}, {fail: true}}, []int32{1, 1}, 0, true},
		{"pruned miss after failure", []*historyPeer{{hit: true, fail: true}, {pruned: true}}, []int32{1, 1}, 0, true},
		{"failed stream then pruned hit", []*historyPeer{{hit: true, fail: true}, {pruned: true, hit: true}}, []int32{1, 1}, 1, false},
		{"only failed streams", []*historyPeer{{hit: true, fail: true}, {fail: true}}, []int32{1, 1}, 0, true},
		{"later archive", []*historyPeer{{pruned: true}, {fail: true}, {hit: true}}, []int32{1, 1, 1}, 1, false},
		{"wrong network", []*historyPeer{{pruned: true}, {fakeBaseNodeServer: fakeBaseNodeServer{network: 38}, hit: true}}, []int32{1, 0}, 0, true},
		{"unsynced", []*historyPeer{{fakeBaseNodeServer: fakeBaseNodeServer{unsynced: true}, hit: true}, {pruned: true}}, []int32{0, 1}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := historyClient(t, tc.peers...)
			rows, err := c.SearchPaymentReferences(t.Context(), []string{strings.Repeat("31", 32)})
			if len(rows) != tc.hits || (err != nil) != tc.fail {
				t.Fatalf("rows=%d err=%v", len(rows), err)
			}
			for i, peer := range tc.peers {
				if peer.reads.Load() != tc.reads[i] || peer.checks.Load() > 1 {
					t.Fatalf("peer %d: calls=%d probes=%d", i, peer.reads.Load(), peer.checks.Load())
				}
			}
		})
	}
}

func TestHistoricalSearchBudget(t *testing.T) {
	c := historyClient(t, &historyPeer{pruned: true}, &historyPeer{fakeBaseNodeServer: fakeBaseNodeServer{hangTip: true}}, &historyPeer{hit: true})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if rows, err := c.SearchPaymentReferences(ctx, []string{strings.Repeat("31", 32)}); err != nil || len(rows) != 1 {
		t.Fatalf("stalled peer prevented failover: %v, %v", rows, err)
	}
	cancel()
	if _, err := c.SearchKernels(ctx, []*tg.Signature{{}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation: %v", err)
	}
}
