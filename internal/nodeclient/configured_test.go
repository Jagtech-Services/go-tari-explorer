package nodeclient

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func (f *fakeBaseNodeServer) GetVersion(context.Context, *tg.Empty) (*tg.BaseNodeGetVersionResponse, error) {
	f.checks.Add(1)
	return &tg.BaseNodeGetVersionResponse{Network: f.network}, nil
}

func (f *fakeBaseNodeServer) ListHeaders(req *tg.ListHeadersRequest, s tg.BaseNode_ListHeadersServer) error {
	return s.Send(&tg.BlockHeaderResponse{Header: &tg.BlockHeader{
		Height: req.FromHeight, Hash: bytes.Repeat([]byte{byte(req.FromHeight + 1)}, 32), PrevHash: make([]byte, 32), Pow: &tg.ProofOfWork{},
	}})
}

func TestNewConfigured_FailClosed(t *testing.T) {
	t.Setenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET", "")
	t.Setenv("TARI_EXPLORER_NETWORK", "")
	t.Setenv("TARI_EXPLORER_GENESIS_HASH", "")
	if _, err := NewConfigured([]string{"local"}); err == nil {
		t.Fatal("accepted unknown network")
	}
	t.Setenv("TARI_EXPLORER_NETWORK", "0")
	t.Setenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET", "not-a-boolean")
	if _, err := NewConfigured([]string{"local"}); err == nil {
		t.Fatal("ignored invalid local exemption")
	}
}

func TestLiveNetworkAndSyncValidation(t *testing.T) {
	for _, tc := range []struct {
		name, network, genesis string
		id                     uint32
		unsynced, valid        bool
	}{
		{"matching", "0", "", 0, false, true},
		{"trusted genesis", "", strings.Repeat("01", 32), 38, false, true},
		{"foreign genesis", "38", strings.Repeat("ab", 32), 38, false, false},
		{"wrong network", "0", "", 38, false, false},
		{"unsynced", "0", "", 0, true, false},
		{"explicit LocalNet", "16", "", 16, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET", "true")
			t.Setenv("TARI_EXPLORER_NETWORK", tc.network)
			t.Setenv("TARI_EXPLORER_GENESIS_HASH", tc.genesis)
			fake := &fakeBaseNodeServer{network: tc.id, unsynced: tc.unsynced}
			server, cleanup := startFakeServer(t, fake)
			defer cleanup()
			c, err := NewConfigured(server.hosts, server.opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			_, err = c.GetMempoolStats(t.Context())
			if (err == nil) != tc.valid || (fake.statsReads.Load() > 0) != tc.valid {
				t.Fatalf("unexpected response err=%v reads=%d", err, fake.statsReads.Load())
			}
		})
	}
}

func TestLiveFailoverAndCache(t *testing.T) {
	t.Setenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET", "")
	t.Setenv("TARI_EXPLORER_NETWORK", "38")
	t.Setenv("TARI_EXPLORER_GENESIS_HASH", "")
	primary := &fakeBaseNodeServer{network: 0}
	secondary := &fakeBaseNodeServer{network: 38}
	server, cleanup := startFakeServerPair(t, primary, secondary)
	defer cleanup()
	c, err := NewConfigured(server.hosts, server.opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if _, err := c.GetMempoolStats(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if primary.statsReads.Load() != 0 || secondary.statsReads.Load() != 16 || secondary.checks.Load() != 1 {
		t.Fatalf("primary reads=%d secondary reads=%d probes=%d", primary.statsReads.Load(), secondary.statsReads.Load(), secondary.checks.Load())
	}
	c.live[1].until = time.Now().Add(-time.Second)
	if _, err := c.GetMempoolStats(t.Context()); err != nil || secondary.checks.Load() != 2 {
		t.Fatalf("did not refresh expired check: err=%v probes=%d", err, secondary.checks.Load())
	}
}

func TestLiveGenesisSource(t *testing.T) {
	t.Setenv("TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET", "")
	t.Setenv("TARI_EXPLORER_NETWORK", "0")
	t.Setenv("TARI_EXPLORER_GENESIS_HASH", "")
	fake := &fakeBaseNodeServer{}
	server, cleanup := startFakeServer(t, fake)
	defer cleanup()
	c, err := NewConfigured(server.hosts, server.opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var hash string
	var dbErr error
	var reads int
	c.SetGenesisSource(func(context.Context) (string, error) { reads++; return hash, dbErr })
	for range 2 {
		if _, err := c.GetMempoolStats(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if reads != 1 {
		t.Fatalf("unexpected DB reads before expiry: %d", reads)
	}
	c.live[0].until = time.Now().Add(-time.Second)
	hash = strings.Repeat("02", 32)
	if _, err := c.GetMempoolStats(t.Context()); err == nil {
		t.Fatal("accepted the wrong chain after bootstrap")
	}
	dbErr = context.DeadlineExceeded
	hash = ""
	if _, err := c.GetMempoolStats(t.Context()); err == nil {
		t.Fatal("ignored database lookup failure")
	}
	dbErr = nil
	hash = strings.Repeat("01", 32)
	if _, err := c.GetMempoolStats(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reads != 4 || fake.statsReads.Load() != 3 {
		t.Fatalf("DB calls=%d stats calls=%d", reads, fake.statsReads.Load())
	}
}
