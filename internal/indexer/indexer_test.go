package indexer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

// indexerTestDSN returns the Postgres connection string this file's tests run
// against: a dedicated throwaway database, distinct from every other package's own
// test database (see AGENTS.md / this repo's embedded-pg convention). Override with
// TARI_EXPLORER_INDEXER_TEST_POSTGRES_DSN in CI or a different local setup.
func indexerTestDSN() string {
	if v := os.Getenv("TARI_EXPLORER_INDEXER_TEST_POSTGRES_DSN"); v != "" {
		return v
	}
	return "postgres://postgres@localhost:5433/tari_explorer_indexer_test?sslmode=disable&host=/workspace/pg-embed/sockets"
}

// openIndexerTestDB connects to indexerTestDSN(), runs migrations, and truncates
// `blocks` (and its dependents) so each test starts from a clean slate. Skips the
// test (not fails) if the database isn't reachable, matching every other DB-backed
// test suite's convention in this repo.
func openIndexerTestDB(t *testing.T) *db.DB {
	t.Helper()
	ctx := context.Background()

	d, err := db.Connect(ctx, indexerTestDSN())
	if err != nil {
		if os.Getenv("TARI_EXPLORER_INDEXER_TEST_POSTGRES_DSN") != "" {
			t.Fatal("configured indexer test database is unreachable")
		}
		t.Skip("indexer: test postgres unreachable")
	}
	t.Cleanup(d.Close)

	if err := d.Migrate(ctx); err != nil {
		t.Fatalf("indexer: migrate: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, `TRUNCATE TABLE kernels, outputs, block_kernels, blocks, chain_state, difficulty_snapshots, template_difficulty_snapshots CASCADE`); err != nil {
		t.Fatalf("indexer: truncate: %v", err)
	}
	return d
}

// These fixtures speak the same gRPC interface as the node. Each peer is
// immutable once served, so a new follower can simulate restart or a fork.
type testPeer struct {
	tg.UnimplementedBaseNodeServer
	tip, work, fork, pruned uint64
	network                 uint32
	fault                   string
	calls                   atomic.Int32
	genesis                 []byte
	customize               func(*tg.Block)
	onHeaders               func(first, count uint64)
	headerError             func(first, count uint64) error
	onBlocks                func(context.Context, uint64) error
}

func (p *testPeer) hash(h uint64) []byte {
	if h == 0 && p.genesis != nil {
		return bytes.Clone(p.genesis)
	}
	b := make([]byte, 32)
	binary.BigEndian.PutUint64(b[24:], h)
	b[0] = 0xaa
	if p.fork != 0 && h >= p.fork {
		b[0] = 0xbb
	}
	if p.fault == "foreign genesis" {
		b[0] = 0xcc
	}
	return b
}
func (p *testPeer) block(h uint64) *tg.Block {
	prev := make([]byte, 32)
	if h != 0 {
		prev = p.hash(h - 1)
	}
	if p.fault == "broken link" && h == 3 {
		prev[0]++
	}
	algo := h % 4
	if p.fault == "unknown algo" && h != 0 {
		algo = 4
	}
	b := &tg.Block{
		Header: &tg.BlockHeader{Height: h, Timestamp: 1700000000 + h, Hash: p.hash(h), PrevHash: prev, Pow: &tg.ProofOfWork{PowAlgo: algo}},
		Body:   &tg.AggregateBody{},
	}
	if p.customize != nil {
		defer p.customize(b)
	}
	if h == 0 {
		return b
	}
	b.Body.Kernels = []*tg.TransactionKernel{{Hash: p.hash(h), Excess: p.hash(h), ExcessSig: &tg.Signature{PublicNonce: p.hash(h + 1), Signature: p.hash(h)}}}
	b.Body.Outputs = []*tg.TransactionOutput{{Features: &tg.OutputFeatures{OutputType: 1, CoinbaseExtra: []byte("WUFJagtechE0")}, Commitment: p.hash(h)}}
	if h == 4 {
		b.Body.Outputs = append(b.Body.Outputs, &tg.TransactionOutput{Features: &tg.OutputFeatures{OutputType: 1, CoinbaseExtra: []byte("pool.kryptex.com")}, Commitment: p.hash(h + 100)})
	}
	if h == 6 {
		b.Body.Outputs[0].Features.CoinbaseExtra = []byte("WUFJag\xff\x00test")
	}
	if p.fault == "missing body" {
		b.Body = nil
	}
	return b
}
func (p *testPeer) GetVersion(ctx context.Context, _ *tg.Empty) (*tg.BaseNodeGetVersionResponse, error) {
	return &tg.BaseNodeGetVersionResponse{Network: p.network, Version: "6.3.0"}, nil
}
func (p *testPeer) GetTipInfo(ctx context.Context, _ *tg.Empty) (*tg.TipInfoResponse, error) {
	work := make([]byte, 64)
	tip, score := p.tip, p.work
	if p.fault == "tip advanced" && p.calls.Load() != 0 {
		tip++
		score++
	}
	binary.BigEndian.PutUint64(work[56:], score)
	return &tg.TipInfoResponse{Metadata: &tg.MetaData{BestBlockHeight: tip, BestBlockHash: p.hash(tip), AccumulatedDifficulty: work, PrunedHeight: p.pruned}, InitialSyncAchieved: p.fault != "unsynced", BaseNodeState: tg.BaseNodeState_LISTENING, FailedCheckpoints: p.fault == "failed checkpoints"}, nil
}
func (p *testPeer) GetBlocks(req *tg.GetBlocksRequest, s tg.BaseNode_GetBlocksServer) error {
	p.calls.Add(1)
	if p.onBlocks != nil {
		if err := p.onBlocks(s.Context(), req.Heights[0]); err != nil {
			return err
		}
	}
	heights := slices.Clone(req.Heights)
	slices.Reverse(heights) // the upstream protocol explicitly allows this
	for _, h := range heights {
		if p.fault == "missing" && h == 2 {
			continue
		}
		if err := s.Send(&tg.HistoricalBlock{Block: p.block(h)}); err != nil {
			return err
		}
		if p.fault == "interrupted" {
			return status.Error(codes.Internal, "interrupted")
		}
		if p.fault == "duplicate" {
			return s.Send(&tg.HistoricalBlock{Block: p.block(h)})
		}
	}
	if p.fault == "extra" {
		return s.Send(&tg.HistoricalBlock{Block: p.block(p.tip + 1)})
	}
	return nil
}
func (p *testPeer) ListHeaders(req *tg.ListHeadersRequest, s tg.BaseNode_ListHeadersServer) error {
	if p.onHeaders != nil {
		p.onHeaders(req.FromHeight, req.NumHeaders)
	}
	if p.headerError != nil {
		if err := p.headerError(req.FromHeight, req.NumHeaders); err != nil {
			return err
		}
	}
	if req.Sorting != tg.Sorting_SORTING_ASC {
		return status.Error(codes.InvalidArgument, "expected ASC")
	}
	for i := uint64(0); i < req.NumHeaders; i++ {
		h := req.FromHeight + i
		b := p.block(h)
		if p.fault == "header change" && h > 0 {
			b.Header.Hash[0]++
		}
		if p.fault == "missing header" && h > 0 {
			continue
		}
		info := &tg.BlockHeaderResponse{Header: b.Header, Difficulty: 393350, Reward: 18462816327, NumTransactions: uint32(len(b.Body.GetKernels()))}
		if h == 0 {
			info.Reward = 0
		}
		if p.fault == "uint64" {
			info.Difficulty = math.MaxUint64
			info.Reward = math.MaxUint64
		}
		if err := s.Send(info); err != nil {
			return err
		}
	}
	return nil
}
func (p *testPeer) GetNetworkDifficulty(req *tg.HeightRequest, s tg.BaseNode_GetNetworkDifficultyServer) error {
	if req.StartHeight == 0 {
		return status.Error(codes.InvalidArgument, "genesis has no target")
	}
	for h := req.StartHeight; h <= req.EndHeight; h++ {
		adjusted := uint64(320000)
		diff := &tg.NetworkDifficultyResponse{Height: h, Timestamp: 1700000000 + h, PowAlgo: h % 4, Difficulty: 10000, AdjustedDifficulty: &adjusted}
		for _, out := range p.block(h).GetBody().GetOutputs() {
			diff.NumCoinbases++
			diff.CoinbaseExtras = append(diff.CoinbaseExtras, out.Features.CoinbaseExtra)
		}
		switch p.fault {
		case "below target":
			adjusted = 400000
		case "invalid adjustment":
			adjusted = 9999
		case "wrong coinbase":
			diff.CoinbaseExtras[0] = []byte("wrong")

		case "older":
			diff.AdjustedDifficulty = nil
		case "wrong height":
			diff.Height++
		case "wrong timestamp":
			diff.Timestamp++
		case "wrong algo":
			diff.PowAlgo++
		case "no target":
			continue
		case "denied":
			return status.Error(codes.PermissionDenied, "no difficulty")
		case "uint64":
			diff.Difficulty = math.MaxUint64
			adjusted = math.MaxUint64
		}
		if err := s.Send(diff); err != nil {
			return err
		}
	}
	return nil
}
func makeIndexer(t *testing.T, d *db.DB, peers ...*testPeer) *Indexer {
	t.Helper()
	listeners := map[string]*bufconn.Listener{}
	var names []string
	for i, p := range peers {
		name := fmt.Sprintf("node%d", i)
		names = append(names, "passthrough:///"+name)
		lis := bufconn.Listen(1024 * 1024)
		listeners[name] = lis
		srv := grpc.NewServer()
		tg.RegisterBaseNodeServer(srv, p)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(func() { srv.Stop(); _ = lis.Close() })
	}
	node, err := nodeclient.New(names, grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) { return listeners[addr].DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return New(node, d)
}
func state(t *testing.T, d *db.DB) db.ChainState {
	t.Helper()
	got, err := d.ChainState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return got
}
func synchronize(t *testing.T, ix *Indexer) {
	t.Helper()
	for i := 0; i < 20; i++ {
		more, err := ix.Sync(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			return
		}
	}
	t.Fatal("follower failed to converge")
}
func checkChain(t *testing.T, d *db.DB, p *testPeer, first uint64) {
	t.Helper()
	st := state(t, d)
	if !st.Initialized || st.Height != p.tip || st.Start != first || st.Hash != hex.EncodeToString(p.hash(p.tip)) || st.Quarantined || st.VerifiedAt == nil {
		t.Fatalf("bad checkpoint %+v", st)
	}
	got, err := d.ListBlocks(t.Context(), math.MaxInt64, 1000)
	if err != nil || len(got) != int(p.tip-first+1) {
		t.Fatalf("unexpected coverage count %d: %v", len(got), err)
	}
	for i, b := range got {
		h := p.tip - uint64(i)
		want := p.block(h)
		if b.Height != h || b.Hash != hex.EncodeToString(want.Header.Hash) || b.PrevHash != hex.EncodeToString(want.Header.PrevHash) {
			t.Fatalf("wrong branch at %d", h)
		}
		detail, err := d.BlockDetail(t.Context(), h)
		if err != nil {
			t.Fatal(err)
		}
		if len(detail.Outputs) != len(want.Body.Outputs) || len(detail.Kernels) != len(want.Body.Kernels) {
			t.Fatalf("incomplete body at %d", h)
		}
		if h == 0 {
			continue
		}
		if !bytes.Equal(detail.Outputs[0].Commitment, p.hash(h)) || !bytes.Equal(detail.Kernels[0].Hash, p.hash(h)) {
			t.Fatalf("wrong branch children at %d", h)
		}
		if !bytes.Equal(detail.Outputs[0].CoinbaseExtra, want.Body.Outputs[0].Features.CoinbaseExtra) {
			t.Fatalf("extra changed at %d", h)
		}
		if h == 4 && b.PoolTag != nil {
			t.Errorf("mixed coinbase attributed to %q", *b.PoolTag)
		}
		if b.RewardMicroMinotari != 18462816327 {
			t.Errorf("header reward lost at %d", h)
		}
	}
}

func TestIndexBlock_CapturesAdjustedDifficulty(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 35, work: 100}
	ix := makeIndexer(t, d, p)
	if err := ix.Backfill(t.Context(), 0, 0); err != nil {
		t.Fatal(err)
	}
	synchronize(t, ix)
	checkChain(t, d, p, 0)
	b, err := d.GetBlock(t.Context(), 35)
	if err != nil || b.Difficulty != 10000 || b.AdjustedDifficulty == nil || *b.AdjustedDifficulty != 320000 || b.AchievedDifficulty == nil || *b.AchievedDifficulty != 393350 {
		t.Fatalf("capture: %+v %v", b, err)
	}
}
func TestIndexBlock_MissingAdjustedDifficultyLeavesColumnNull(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 2, work: 100, fault: "older"}
	ix := makeIndexer(t, d, p)
	if err := ix.Backfill(t.Context(), 1, 2); err != nil {
		t.Fatal(err)
	}
	b, err := d.GetBlock(t.Context(), 1)
	if err != nil || b.AdjustedDifficulty != nil {
		t.Fatalf("expected unknown adjustment, got %v %v", b.AdjustedDifficulty, err)
	}
}
func TestIndexBlock_CapturesAchievedDifficulty(t *testing.T) {
	d := openIndexerTestDB(t)
	ix := makeIndexer(t, d, &testPeer{tip: 1, work: 1, fault: "uint64"})
	synchronize(t, ix)
	b, err := d.GetBlock(t.Context(), 1)
	if err != nil || b.Difficulty != math.MaxUint64 || b.AchievedDifficulty == nil || *b.AchievedDifficulty != math.MaxUint64 || b.AdjustedDifficulty == nil || *b.AdjustedDifficulty != math.MaxUint64 || b.RewardMicroMinotari != math.MaxUint64 {
		t.Fatalf("uint64 boundary: %+v %v", b, err)
	}
}

// The earlier tests accepted failed lookups as zero difficulty or absent
// achieved scores. Those rows permanently corrupted averages. A complete
// hash-bound batch is now mandatory, with only pre-TIP-004 adjustments optional.
func TestRejectIncompleteOrConflictingBatches(t *testing.T) {
	d := openIndexerTestDB(t)
	for _, fault := range []string{"missing", "extra", "duplicate", "interrupted", "unknown algo", "broken link", "header change", "missing header", "missing body", "below target", "invalid adjustment", "no target", "wrong height", "wrong coinbase", "wrong timestamp", "wrong algo", "denied", "unsynced", "failed checkpoints"} {
		t.Run(fault, func(t *testing.T) {
			p := &testPeer{tip: 4, work: 20, fault: fault}
			ix := makeIndexer(t, d, p)
			if err := ix.Backfill(t.Context(), 1, 4); err == nil {
				t.Fatal("invalid range accepted")
			}
			if state(t, d).Initialized {
				t.Fatal("invalid data published")
			}
		})
	}
}
func TestReorganize(t *testing.T) {
	for _, tc := range []struct {
		name          string
		depth, newTip uint64
	}{
		{"equal1", 1, 35}, {"equal2", 2, 35}, {"taller20", 20, 38}, {"taller21", 21, 38}, {"shorter", 3, 33},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := openIndexerTestDB(t)
			a := &testPeer{tip: 35, work: 100}
			synchronize(t, makeIndexer(t, d, a))
			b := &testPeer{tip: tc.newTip, work: 101, fork: 36 - tc.depth}
			ix := makeIndexer(t, d, a, b)
			ix.MaxReorgDepth = tc.depth
			synchronize(t, ix)
			checkChain(t, d, b, 0)
			if _, err := d.FindKernelByExcessSigSignature(t.Context(), a.hash(35)); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("orphan kernel remains: %v", err)
			}
			if _, err := d.FindOutputByCommitment(t.Context(), a.hash(35)); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("orphan output remains: %v", err)
			}
		})
	}
}
func TestDeepReorgQuarantineAndRecovery(t *testing.T) {
	d := openIndexerTestDB(t)
	a := &testPeer{tip: 35, work: 100}
	synchronize(t, makeIndexer(t, d, a))
	b := &testPeer{tip: 36, work: 110, fork: 15}
	ix := makeIndexer(t, d, b)
	ix.MaxReorgDepth = 20
	if _, err := ix.Sync(t.Context()); err == nil {
		t.Fatal("deep fork accepted")
	}
	st := state(t, d)
	if !st.Quarantined || st.Hash != hex.EncodeToString(a.hash(35)) {
		t.Fatalf("expected quarantine preserving old checkpoint: %+v", st)
	}
	if err := ix.BackfillToTip(t.Context(), 15); err == nil {
		t.Fatal("backfill bypassed quarantine")
	}
	ix.MaxReorgDepth = 21
	synchronize(t, ix)
	checkChain(t, d, b, 0)
}
func TestBackfillCoverageAndBranchGuards(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 55, work: 100}
	ix := makeIndexer(t, d, p)
	ix.BootstrapHeight = 40
	synchronize(t, ix)
	if err := ix.Backfill(t.Context(), 0, 38); err == nil {
		t.Fatal("disjoint prepend succeeded")
	}
	if err := ix.Backfill(t.Context(), 0, 39); err != nil {
		t.Fatal(err)
	}
	checkChain(t, d, p, 0)
	lagging := makeIndexer(t, d, &testPeer{tip: 54, work: 90})
	if _, err := lagging.Sync(t.Context()); err == nil {
		t.Fatal("lagging tip accepted")
	}
	wrong := makeIndexer(t, d, &testPeer{tip: 56, work: 110, fault: "foreign genesis"})
	if _, err := wrong.Sync(t.Context()); err == nil {
		t.Fatal("wrong genesis accepted")
	}
	fork := makeIndexer(t, d, &testPeer{tip: 55, work: 110, fork: 50})
	if err := fork.Backfill(t.Context(), 50, 55); err == nil {
		t.Fatal("backfill replaced canonical branch")
	}
	checkChain(t, d, p, 0)
}
func TestFailoverAndNetworkIdentity(t *testing.T) {
	d := openIndexerTestDB(t)
	primary := &testPeer{tip: 10, work: 10, fault: "denied", network: 38}
	secondary := &testPeer{tip: 10, work: 10, network: 38}
	other := &testPeer{tip: 22, work: 50}
	ix := makeIndexer(t, d, primary, secondary, other)
	n := uint32(38)
	ix.Node.ExpectedNetwork = &n
	// These peers deliberately use a synthetic genesis on Esmeralda's
	// network byte. Explicitly pin it as we would for a private fork.
	ix.GenesisHash = hex.EncodeToString(primary.hash(0))
	synchronize(t, ix)
	if other.calls.Load() != 0 || primary.calls.Load() != 1 || secondary.calls.Load() != 1 {
		t.Fatal("used wrong network or failed to recover")
	}
	checkChain(t, d, secondary, 0)
}
func TestArchiveFloorAndLocalNetOptIn(t *testing.T) {
	d := openIndexerTestDB(t)
	pruned := makeIndexer(t, d, &testPeer{tip: 10, work: 10, pruned: 3})
	if _, err := pruned.Sync(t.Context()); err == nil {
		t.Fatal("read below archive floor")
	}
	for _, id := range []uint32{0, 16} {
		ix := makeIndexer(t, d, &testPeer{tip: 1, work: 5, network: id, fault: "unsynced"})
		ix.Node.AllowUnsyncedLocalNet = true
		if _, err := ix.Sync(t.Context()); (err == nil) != (id == 16) {
			t.Fatalf("network=%d err=%v", id, err)
		}
	}
}
func TestAtomicFailureAndRestart(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 12, work: 10}
	ix := makeIndexer(t, d, p)
	if err := ix.Backfill(t.Context(), 0, 10); err != nil {
		t.Fatal(err)
	}
	_, err := d.Pool.Exec(t.Context(), "ALTER TABLE outputs ADD CONSTRAINT injected_failure CHECK(block_height <> 11)")
	if err != nil {
		t.Fatal(err)
	}
	_, failure := ix.Sync(t.Context())
	_, err = d.Pool.Exec(t.Context(), "ALTER TABLE outputs DROP CONSTRAINT injected_failure")
	if err != nil {
		t.Fatal(err)
	}
	if failure == nil || state(t, d).Height != 10 {
		t.Fatal("fault advanced checkpoint")
	}
	if _, err := d.GetBlock(t.Context(), 11); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("partial header: %v", err)
	}
	synchronize(t, makeIndexer(t, d, p))
	checkChain(t, d, p, 0)
}
func TestFollowCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := new(Indexer).Follow(ctx, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestConflictingHeadsQuarantineUntilProgress(t *testing.T) {
	d := openIndexerTestDB(t)
	a := &testPeer{tip: 12, work: 10}
	synchronize(t, makeIndexer(t, d, a))
	competing := &testPeer{tip: 12, work: 10, fork: 11}
	ix := makeIndexer(t, d, a, competing)
	if _, err := ix.Sync(t.Context()); !errors.Is(err, nodeclient.ErrConflictingTips) || !state(t, d).Quarantined {
		t.Fatalf("unresolved competing heads should quarantine: %v", err)
	}
	if _, err := makeIndexer(t, d, a).Sync(t.Context()); err == nil || !state(t, d).Quarantined {
		t.Fatal("accepting the previous tip again would hide the fork")
	}
	newHead := &testPeer{tip: 13, work: 12, fork: 11}
	synchronize(t, makeIndexer(t, d, newHead))
	checkChain(t, d, newHead, 0)
}

func TestNoCrossBranchFallback(t *testing.T) {
	d := openIndexerTestDB(t)
	denied := &testPeer{tip: 12, work: 11, fault: "denied"}
	fork := &testPeer{tip: 12, work: 10, fork: 11}
	if _, err := makeIndexer(t, d, denied, fork).Sync(t.Context()); err == nil || state(t, d).Initialized || fork.calls.Load() != 0 {
		t.Fatal("substituted a peer advertising a different head")
	}
}

func TestReplayPreservesMeasurements(t *testing.T) {
	d := openIndexerTestDB(t)
	a := &testPeer{tip: 12, work: 10}
	synchronize(t, makeIndexer(t, d, a))
	for _, fault := range []string{"older", "denied"} {
		ix := makeIndexer(t, d, &testPeer{tip: 12, work: 10, fault: fault})
		err := ix.Backfill(t.Context(), 3, 7)
		if (err == nil) != (fault == "older") {
			t.Fatalf("%s replay: %v", fault, err)
		}
		b, err := d.GetBlock(t.Context(), 3)
		if err != nil || b.AdjustedDifficulty == nil || *b.AdjustedDifficulty != 320000 || state(t, d).Work == "" {
			t.Fatalf("lost measurements during %q: %+v err=%v", fault, b, err)
		}
	}
	checkChain(t, d, a, 0)
}

func TestAtomicReorgFailure(t *testing.T) {
	d := openIndexerTestDB(t)
	a := &testPeer{tip: 12, work: 10}
	synchronize(t, makeIndexer(t, d, a))
	b := &testPeer{tip: 12, work: 11, fork: 10}
	ix := makeIndexer(t, d, b)
	if _, err := d.Pool.Exec(t.Context(), "ALTER TABLE outputs ADD CONSTRAINT inject_reorg_fault CHECK (block_height <> 11 OR get_byte(commitment,0) <> 187)"); err != nil {
		t.Fatal(err)
	}
	_, fault := ix.Sync(t.Context())
	if _, err := d.Pool.Exec(t.Context(), "ALTER TABLE outputs DROP CONSTRAINT inject_reorg_fault"); err != nil {
		t.Fatal(err)
	}
	st := state(t, d)
	if fault == nil || !st.Quarantined || st.Hash != hex.EncodeToString(a.hash(12)) {
		t.Fatalf("published failed fork: %v %+v", fault, st)
	}
	for h := uint64(10); h <= 12; h++ {
		row, err := d.BlockDetail(t.Context(), h)
		if err != nil || row.Block.Hash != hex.EncodeToString(a.hash(h)) || len(row.Outputs) != 1 || len(row.Kernels) != 1 || !bytes.Equal(row.Outputs[0].Commitment, a.hash(h)) || !bytes.Equal(row.Kernels[0].Hash, a.hash(h)) {
			t.Fatalf("damaged previous branch at %d: %v", h, err)
		}
	}
	synchronize(t, ix)
	checkChain(t, d, b, 0)
}

func TestBackfillRefreshesTipBeforeFinalPage(t *testing.T) {
	d := openIndexerTestDB(t)
	p := &testPeer{tip: 24, work: 100, fault: "tip advanced"}
	ix := makeIndexer(t, d, p)
	if err := ix.BackfillToTip(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	if s := state(t, d); s.Height != 24 || s.Work != "" || s.VerifiedAt != nil {
		t.Fatalf("backfill certified stale checkpoint: %+v", s)
	}
	synchronize(t, ix)
	checkChain(t, d, &testPeer{tip: 25, work: 101}, 0)
}
