package indexer

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/jackc/pgx/v5"
)

func TestResolveGenesis(t *testing.T) {
	main, esme, local, custom := uint32(0), uint32(38), uint32(16), uint32(42)
	const mainHash = "01f0cf665bd4cd31cbb2b2470236389c483522b350335e10a4a5dca34cb85990"
	const esmeHash = "3c3681ad318eb54ca3f3e8aed79d3d207d94a5291aec84ba1a0b628633db3621"
	fork := strings.Repeat("c0", 32)
	for _, tc := range []struct {
		network           *uint32
		trusted, expected string
		reject            bool
	}{
		{&main, "", mainHash, false}, {&esme, "", esmeHash, false}, {&local, "", "", false}, {&custom, "", "", false},
		{&main, strings.ToUpper(mainHash), mainHash, false}, {nil, esmeHash, esmeHash, false},
		{&main, fork, fork, false}, {&local, fork, fork, false}, {&custom, fork, fork, false},
		{&main, esmeHash, "", true}, {&esme, mainHash, "", true}, {&local, esmeHash, "", true},
		{&custom, mainHash, "", true}, {nil, "short", "", true},
	} {
		got, err := ResolveGenesis(tc.network, tc.trusted)
		if got != tc.expected || (err != nil) != tc.reject {
			t.Fatalf("identity %+v resolved to %q, %v", tc, got, err)
		}
	}
}

func TestPublicHashRequiresMatchingPeerNetwork(t *testing.T) {
	d := openIndexerTestDB(t)
	p := publicPeer(t, 0, 1, 10, nil)
	p.network = 16
	ix := makeIndexer(t, d, p)
	ix.GenesisHash = hex.EncodeToString(p.genesis)
	if _, err := ix.Sync(t.Context()); err == nil || p.calls.Load() != 0 || state(t, d).Initialized {
		t.Fatal("hash-only bootstrap accepted a conflicting peer network")
	}
}

// These synthetic peers use the public genesis identity and body sizes.
// Both RPCs use the same mutation so ListHeaders.num_transactions agrees
// with GetBlocks even when the indicated kernel set is incomplete.
func publicPeer(t *testing.T, network uint32, tip, work uint64, mutate func(*tari.Block)) *testPeer {
	t.Helper()
	hash, inputs, outputs, kernels := "01f0cf665bd4cd31cbb2b2470236389c483522b350335e10a4a5dca34cb85990", 253, 674, 254
	if network == 38 {
		hash, inputs, outputs, kernels = "3c3681ad318eb54ca3f3e8aed79d3d207d94a5291aec84ba1a0b628633db3621", 313, 794, 314
	}
	genesis, err := hex.DecodeString(hash)
	if err != nil {
		t.Fatal(err)
	}
	p := &testPeer{network: network, genesis: genesis, tip: tip, work: work}
	p.customize = func(b *tari.Block) {
		h := b.Header.Height
		b.Header.KernelMmrSize = uint64(kernels) + h
		b.Header.OutputMmrSize = uint64(outputs-inputs) + h
		if h == 0 {
			b.Body.Inputs = make([]*tari.TransactionInput, inputs)
			for i := range inputs {
				b.Body.Inputs[i] = &tari.TransactionInput{}
			}
			for i := range outputs {
				b.Body.Outputs = append(b.Body.Outputs, &tari.TransactionOutput{
					Features: &tari.OutputFeatures{}, Commitment: p.hash(1_000 + uint64(i)),
				})
			}
			for i := range kernels {
				id := p.hash(2_000 + uint64(i))
				b.Body.Kernels = append(b.Body.Kernels, &tari.TransactionKernel{
					Hash: id, Excess: id, ExcessSig: &tari.Signature{PublicNonce: id, Signature: id},
				})
			}
		}
		// Public-network projections require complete V0 output preimages.
		zero := make([]byte, 32)
		sig := &tari.ComAndPubSignature{EphemeralCommitment: zero, EphemeralPubkey: zero, UA: zero, UX: zero, UY: zero}
		d := txhash.New(network)
		for i, o := range b.Body.Outputs {
			o.MetadataSignature = sig
			o.SenderOffsetPublicKey = zero
			o.Covenant = []byte{0}
			digest, err := d.Output(o)
			if err != nil {
				panic(err)
			}
			o.Hash = digest[:]
			if i < len(b.Body.Inputs) {
				b.Body.Inputs[i] = &tari.TransactionInput{Features: o.Features, Commitment: o.Commitment, SenderOffsetPublicKey: zero, MetadataSignature: sig, Covenant: []byte{0}, RangeproofHash: zero}
			}
		}
		for _, in := range b.Body.Inputs {
			in.ScriptSignature = sig
			hash, err := d.Input(in)
			if err != nil {
				panic(err)
			}
			in.Hash = hash[:]
		}
		inRoot, outRoot, err := txhash.BlockRoots(b.Body)
		if err != nil {
			panic(err)
		}
		b.Header.InputMr = inRoot[:]
		b.Header.BlockOutputMr = outRoot[:]
		if mutate != nil {
			mutate(b)
		}
	}
	return p
}

func TestPublicGenesisGuard(t *testing.T) {
	for _, network := range []uint32{0, 38} {
		t.Run(fmt.Sprint(network), func(t *testing.T) {
			d := openIndexerTestDB(t)
			for _, fault := range []string{"empty", "input", "output", "kernel", "parent", "net outputs", "kernel size"} {
				bad := publicPeer(t, network, 1, 10, func(b *tari.Block) {
					if b.Header.Height != 0 {
						return
					}
					switch fault {
					case "empty":
						b.Body = &tari.AggregateBody{}
					case "input":
						b.Body.Inputs = b.Body.Inputs[1:]
					case "output":
						b.Body.Outputs = b.Body.Outputs[1:]
					case "kernel":
						b.Body.Kernels = b.Body.Kernels[1:]
					case "parent":
						b.Header.PrevHash[0] = 1
					case "net outputs":
						b.Header.OutputMmrSize++
					case "kernel size":
						b.Header.KernelMmrSize++
					}
				})
				ix := makeIndexer(t, d, bad)
				ix.Node.ExpectedNetwork = &network
				if _, err := ix.Sync(t.Context()); err == nil || !strings.Contains(err.Error(), "public genesis") {
					t.Fatalf("%s accepted or failed for wrong reason: %v", fault, err)
				}
				if state(t, d).Initialized {
					t.Fatalf("%s advanced checkpoint", fault)
				}
			}
			wrong := &testPeer{network: network, tip: 1, work: 500}
			ix := makeIndexer(t, d, wrong)
			ix.Node.ExpectedNetwork = &network
			if _, err := ix.Sync(t.Context()); err == nil || wrong.calls.Load() != 0 {
				t.Fatal("byte-only public identity trusted another genesis")
			}
			good := publicPeer(t, network, 3, 11, nil)
			ix = makeIndexer(t, d, wrong, good)
			ix.Node.ExpectedNetwork = &network
			ix.PageSize = 1
			if err := ix.BackfillToTip(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
			checkChain(t, d, good, 0)
		})
	}
}

func TestSparsePublicBootstrap(t *testing.T) {
	d := openIndexerTestDB(t)
	// A missing kernel at the start of a sparse batch must be detected
	// against the peer's predecessor even if its body was pruned.
	for _, fault := range []string{"kernel", "parent", "impossible floor"} {
		bad := publicPeer(t, 38, 44, 10, func(b *tari.Block) {
			switch fault {
			case "kernel":
				if b.Header.Height >= 40 {
					b.Header.KernelMmrSize++
				}
			case "parent":
				if b.Header.Height == 40 {
					b.Header.PrevHash[0]++
				}
			case "impossible floor":
				b.Header.KernelMmrSize = b.Header.Height
			}
		})
		bad.pruned = 40
		ix := makeIndexer(t, d, bad)
		ix.BootstrapHeight = 40
		if _, err := ix.Sync(t.Context()); err == nil || state(t, d).Initialized {
			t.Fatalf("accepted %s on a sparse bootstrap", fault)
		}
	}
	good := publicPeer(t, 38, 44, 10, nil)
	good.pruned = 40
	var predecessorReads atomic.Int32
	good.onHeaders = func(first, count uint64) {
		if first == 39 && count == 1 {
			predecessorReads.Add(1)
		}
	}
	ix := makeIndexer(t, d, good)
	ix.BootstrapHeight = 40
	ix.PageSize = 2
	synchronize(t, ix)
	if predecessorReads.Load() != 1 {
		t.Fatal("missing sparse boundary verification")
	}
	checkChain(t, d, good, 40)
}

func TestPublicBoundaryAndRecovery(t *testing.T) {
	d := openIndexerTestDB(t)
	ctx := t.Context()
	damaged := publicPeer(t, 0, 6, 10, func(b *tari.Block) {
		if b.Header.Height >= 3 {
			b.Header.KernelMmrSize++
		}
	})
	ix := makeIndexer(t, d, damaged)
	ix.PageSize = 3
	if err := ix.BackfillToTip(ctx, 0); err == nil || !strings.Contains(err.Error(), "MMR size at 3") {
		t.Fatalf("accepted missing kernel across boundary: %v", err)
	}
	s := state(t, d)
	if s.Height != 2 || s.Revision != 1 || s.Work != "" {
		t.Fatalf("unexpected progress: %+v", s)
	}
	if _, err := d.GetBlock(ctx, 3); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("published partial batch: %v", err)
	}
	// A second peer advertising the identical head can supply a complete
	// replacement batch. The local height 2 anchor requires no archive RPC.
	good := publicPeer(t, 0, 6, 10, func(b *tari.Block) {
		// Same MMR as the first peer, with both kernels at height three.
		if b.Header.Height >= 3 {
			b.Header.KernelMmrSize++
		}
		if b.Header.Height == 3 {
			b.Body.Kernels = append(b.Body.Kernels, &tari.TransactionKernel{
				Hash: damaged.hash(999), Excess: damaged.hash(999),
				ExcessSig: &tari.Signature{PublicNonce: damaged.hash(1000), Signature: damaged.hash(999)},
			})
		}
	})
	var reads atomic.Int32
	good.onHeaders = func(first, count uint64) {
		if first == 2 && count == 1 {
			reads.Add(1)
		}
	}
	ix = makeIndexer(t, d, damaged, good)
	if err := ix.BackfillToTip(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if reads.Load() != 0 || good.calls.Load() != 1 {
		t.Fatal("expected DB predecessor and one complete fallback")
	}
	checkChain(t, d, good, 0)
}

func TestStoredPublicGenesisCannotAnchorIncompleteHistory(t *testing.T) {
	d := openIndexerTestDB(t)
	p := publicPeer(t, 38, 2, 10, nil)
	ix := makeIndexer(t, d, p)
	ctx := t.Context()
	if err := ix.Backfill(ctx, 0, 0); err != nil {
		t.Fatal(err)
	}
	// Simulate an old writer that accepted no child rows at genesis.
	if _, err := d.Pool.Exec(ctx, "DELETE FROM kernels WHERE block_height=0; DELETE FROM outputs WHERE block_height=0; UPDATE blocks SET kernel_count=0, output_count=0 WHERE height=0"); err != nil {
		t.Fatal(err)
	}
	if _, err := ix.Sync(ctx); err == nil || !strings.Contains(err.Error(), "stored public genesis") || state(t, d).Height != 0 {
		t.Fatalf("extended incomplete genesis: %v", err)
	}
	if err := ix.Backfill(ctx, 0, 0); err != nil {
		t.Fatal(err)
	}
	synchronize(t, ix)
	checkChain(t, d, p, 0)
}

func TestPublicPrependValidatesSuccessor(t *testing.T) {
	d := openIndexerTestDB(t)
	good := publicPeer(t, 0, 10, 10, nil)
	if err := makeIndexer(t, d, good).BackfillToTip(t.Context(), 7); err != nil {
		t.Fatal(err)
	}
	// The submitted prefix is internally consistent. Its last MMR size
	// disagrees with the stored successor even though the advertised hashes match.
	bad := publicPeer(t, 0, 10, 10, func(b *tari.Block) {
		if b.Header.Height >= 3 && b.Header.Height <= 6 {
			b.Header.KernelMmrSize++
		}
	})
	if err := makeIndexer(t, d, bad).Backfill(t.Context(), 4, 6); err == nil || !strings.Contains(err.Error(), "MMR size at 7") {
		t.Fatalf("accepted incompatible prefix: %v", err)
	}
	checkChain(t, d, good, 7)
	ix := makeIndexer(t, d, good)
	ix.PageSize = 2
	if err := ix.Backfill(t.Context(), 0, 6); err != nil {
		t.Fatal(err)
	}
	checkChain(t, d, good, 0)
}

func TestPublicReorgValidatesAllPagesBeforeReplacement(t *testing.T) {
	d := openIndexerTestDB(t)
	old := publicPeer(t, 0, 12, 10, nil)
	synchronize(t, makeIndexer(t, d, old))
	broken := publicPeer(t, 0, 13, 11, func(b *tari.Block) {
		if b.Header.Height >= 10 {
			b.Header.KernelMmrSize++
		}
	})
	broken.fork = 7
	ix := makeIndexer(t, d, broken)
	ix.PageSize = 3
	if _, err := ix.Sync(t.Context()); err == nil || !strings.Contains(err.Error(), "MMR size at 10") {
		t.Fatalf("replaced branch without complete kernel evidence: %v", err)
	}
	s := state(t, d)
	if !s.Quarantined || s.Height != 12 || s.Hash != hex.EncodeToString(old.hash(12)) || broken.calls.Load() != 2 {
		t.Fatalf("unexpected checkpoint or page count %+v, %d", s, broken.calls.Load())
	}
	for h := uint64(7); h <= 12; h++ {
		b, err := d.GetBlock(t.Context(), h)
		if err != nil || b.Hash != hex.EncodeToString(old.hash(h)) {
			t.Fatalf("mutated old branch at %d: %v", h, err)
		}
	}
	healthy := publicPeer(t, 0, 13, 11, nil)
	healthy.fork = 7
	ix = makeIndexer(t, d, healthy)
	ix.PageSize = 3
	synchronize(t, ix)
	checkChain(t, d, healthy, 0)
}

func TestPageSizeBounds(t *testing.T) {
	ix := New(nil, nil)
	if ix.PageSize != 20 {
		t.Fatal("changed default page size")
	}
	for _, size := range []uint64{0, 21} {
		ix.PageSize = size
		if err := ix.BackfillToTip(t.Context(), 0); err == nil {
			t.Fatal("invalid backfill page size")
		}
		if _, err := ix.Sync(t.Context()); err == nil {
			t.Fatal("invalid sync page size")
		}
		if err := ix.Follow(t.Context(), time.Second); err == nil {
			t.Fatal("invalid follow page size")
		}
	}
}
