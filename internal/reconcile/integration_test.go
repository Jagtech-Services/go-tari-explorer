package reconcile

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/indexer"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type archive struct {
	tg.UnimplementedBaseNodeServer
	rows     map[uint64]nodeclient.VerifiedBlock
	network  uint32
	work     []byte
	tip      uint64
	fault    string
	requests atomic.Int32
}

func fixture(t *testing.T, fault string) *archive {
	t.Helper()
	f := &archive{fault: fault, network: 16, tip: 4, rows: make(map[uint64]nodeclient.VerifiedBlock)}
	e := newEmission(16)
	prev := make([]byte, 32)
	for height := uint64(0); height <= 4; height++ {
		field := bytes.Repeat([]byte{byte(height + 1)}, 32)
		h := &tg.BlockHeader{Height: height, PrevHash: prev, Version: 0, Timestamp: 1700000000 + height, OutputMr: field, InputMr: field,
			KernelMr: field, KernelMmrSize: height, BlockOutputMr: field, TotalKernelOffset: field, TotalScriptOffset: field, ValidatorNodeMr: field,
			Nonce: math.MaxUint64 - height, Pow: &tg.ProofOfWork{PowAlgo: 2}}
		if fault == "wrong genesis" && height == 0 || fault == "fork" && height == 4 {
			h.Nonce--
		}
		_, hash, err := headerHashes(16, h)
		if err != nil {
			t.Fatal(err)
		}
		h.Hash = hash[:]
		prev = h.Hash
		if fault == "changed data" && height == 1 {
			h.Nonce++
		}
		body := &tg.AggregateBody{}
		row := nodeclient.VerifiedBlock{Block: &tg.Block{Header: h, Body: body}, Header: &tg.BlockHeaderResponse{Header: h, Difficulty: 1}}
		if height != 0 {
			target := uint64(1)
			extra := []byte("WUFJagtechE0")
			if height == 3 {
				extra = []byte{0xff, 0, 1}
			}
			body.Outputs = []*tg.TransactionOutput{{Features: &tg.OutputFeatures{OutputType: 1, CoinbaseExtra: extra, Maturity: math.MaxUint64}, Commitment: field}}
			body.Kernels = []*tg.TransactionKernel{{Hash: field, Excess: field, ExcessSig: &tg.Signature{PublicNonce: field, Signature: field}, Fee: height}}
			row.Difficulty = &tg.NetworkDifficultyResponse{Height: height, PowAlgo: 2, Timestamp: h.Timestamp, Difficulty: 1, AdjustedDifficulty: &target, NumCoinbases: 1, CoinbaseExtras: [][]byte{extra}}
			subsidy, err := e.at(t.Context(), height)
			if err != nil {
				t.Fatal(err)
			}
			row.Header.Reward = subsidy + height
			row.Header.NumTransactions = 1
			row.Header.Difficulty = math.MaxUint64
			if height == 1 {
				switch fault {
				case "missing adjustment":
					row.Difficulty.AdjustedDifficulty = nil
				case "reward":
					row.Header.Reward++
				case "incomplete output":
					body.Outputs[0].Commitment = nil
				case "incomplete kernel":
					body.Kernels[0].Excess = nil
				case "inconsistent coinbase":
					row.Difficulty.CoinbaseExtras = nil
				case "wrong time":
					row.Difficulty.Timestamp++
				}
			}
		}
		f.rows[height] = row
	}
	return f
}

func (f *archive) GetVersion(context.Context, *tg.Empty) (*tg.BaseNodeGetVersionResponse, error) {
	v := &tg.BaseNodeGetVersionResponse{Version: "6.3.0", Network: f.network}
	if f.fault == "wrong network" {
		v.Network = 0
	}
	if f.fault == "unsupported" {
		v.Version = "5.0.0"
	}
	return v, nil
}

func (f *archive) GetTipInfo(context.Context, *tg.Empty) (*tg.TipInfoResponse, error) {
	height := f.tip
	if f.fault == "behind" {
		height--
	}
	meta := &tg.MetaData{BestBlockHeight: height, BestBlockHash: f.rows[height].Block.Header.Hash, AccumulatedDifficulty: []byte{20}}
	if f.work != nil {
		meta.AccumulatedDifficulty = f.work
	}
	if f.fault == "pruned" {
		meta.PrunedHeight = 1
	}
	if f.fault == "work" || f.fault == "archive moved" && f.requests.Load() > 0 {
		meta.AccumulatedDifficulty = []byte{22}
	}
	return &tg.TipInfoResponse{Metadata: meta, BaseNodeState: tg.BaseNodeState_LISTENING, InitialSyncAchieved: f.fault != "unsynced", FailedCheckpoints: f.fault == "checkpoints"}, nil
}

func (f *archive) ListHeaders(req *tg.ListHeadersRequest, s tg.BaseNode_ListHeadersServer) error {
	for i := range req.NumHeaders {
		h := f.rows[req.FromHeight+i].Header
		if h == nil {
			continue
		}
		if err := s.Send(h); err != nil {
			return err
		}
	}
	return nil
}

func (f *archive) GetBlocks(req *tg.GetBlocksRequest, s tg.BaseNode_GetBlocksServer) error {
	attempt := f.requests.Add(1)
	for i := len(req.Heights) - 1; i >= 0; i-- {
		h := req.Heights[i]
		if h == 2 && f.fault == "missing block" {
			continue
		}
		if err := s.Send(&tg.HistoricalBlock{Block: f.rows[h].Block}); err != nil {
			return err
		}
		if f.fault == "duplicate block" {
			return s.Send(&tg.HistoricalBlock{Block: f.rows[h].Block})
		}
		if f.fault == "transport" || f.fault == "transient" && attempt <= 2 {
			return status.Error(codes.Unavailable, "remote-private-message")
		}
	}
	return nil
}

func (f *archive) GetNetworkDifficulty(req *tg.HeightRequest, s tg.BaseNode_GetNetworkDifficultyServer) error {
	if req.StartHeight == 0 {
		return errors.New("genesis has no target")
	}
	for h := req.StartHeight; h <= req.EndHeight; h++ {
		if err := s.Send(f.rows[h].Difficulty); err != nil {
			return err
		}
	}
	return nil
}

func serve(t *testing.T, f tg.BaseNodeServer) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	tg.RegisterBaseNodeServer(srv, f)
	go srv.Serve(l)
	t.Cleanup(srv.Stop)
	return l.Addr().String()
}

// A reader forced read-only at connection startup checks the same isolated
// schema populated by the real indexer through a separate writer connection.
func databases(t *testing.T) (writer, reader *db.DB) {
	t.Helper()
	dsn := os.Getenv("TARI_EXPLORER_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set TARI_EXPLORER_TEST_POSTGRES_DSN to exercise PostgreSQL")
	}
	schema := pgx.Identifier{"reconcile_" + strings.ToLower(rand.Text())}.Sanitize()
	connect := func(readOnly bool) *db.DB {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			t.Fatal("invalid configured test database")
		}
		cfg.ConnConfig.RuntimeParams["search_path"] = schema
		if readOnly {
			cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		}
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal("test database unavailable")
		}
		t.Cleanup(pool.Close)
		return &db.DB{Pool: pool}
	}
	writer = connect(false)
	if _, err := writer.Pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := writer.Pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return writer, connect(true)
}

type report struct {
	Proofs       bodyProofs        `json:"body_checks"`
	Type         string            `json:"type"`
	Matched      bool              `json:"matched"`
	Qualified    bool              `json:"qualified"`
	Complete     bool              `json:"complete"`
	Different    uint64            `json:"different_heights"`
	Index        totals            `json:"index"`
	Archive      totals            `json:"archive"`
	Retries      uint64            `json:"retries"`
	Interval     string            `json:"batch_interval"`
	RawMode      string            `json:"raw_target_verification"`
	Recomputed   map[string]uint64 `json:"recomputed"`
	VerifiedWork string            `json:"verified_checkpoint_work"`
}

func compare(t *testing.T, reader *db.DB, o Options, match, complete bool) (report, string) {
	t.Helper()
	return checkComparison(t, reader, o, match, complete, Compare)
}

func checkComparison(t *testing.T, reader *db.DB, o Options, match, complete bool, run func(context.Context, *db.DB, Options, []string, io.Writer) error) (report, string) {
	t.Helper()
	var out bytes.Buffer
	err := run(t.Context(), reader, o, []string{"source.invalid:123"}, &out)
	text := out.String()
	var summary report
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		summary = report{}
		if err := json.Unmarshal([]byte(line), &summary); err != nil {
			t.Fatalf("invalid manifest %q", line)
		}
	}
	qualified := match && o.Independent && o.Full && o.Network != 16 && summary.Archive.Blocks > 1
	if (err == nil) != match || summary.Type != "summary" || summary.Matched != match || summary.Complete != complete || summary.Qualified != qualified || strings.Contains(text, "remote-private-message") {
		t.Fatalf("summary mismatch %v: %s", err, text)
	}
	return summary, text
}

// Start with the pinned Esmeralda timestamp and body sizes. Replace
// all three roots and the hash to match synthetic transactions, then
// append four synthetic RXM blocks spaced 30 seconds apart.
func esmeraldaPrefix(t *testing.T) *archive {
	t.Helper()
	f := fixture(t, "")
	f.network = 38
	// One at genesis plus four raw RXM targets, with other factors still one.
	f.work = []byte{0x06, 0x68, 0xa1} // 420001
	raw, err := os.ReadFile("testdata/esmeralda-genesis.json")
	if err != nil {
		t.Fatal(err)
	}
	g := new(tg.BlockHeader)
	if err := json.Unmarshal(raw, g); err != nil {
		t.Fatal(err)
	}

	row := f.rows[0]
	row.Header.Header, row.Block.Header, row.Header.NumTransactions = g, g, 314
	body := row.Block.Body
	body.Inputs = make([]*tg.TransactionInput, 313)
	for i := range 794 {
		id := make([]byte, 32)
		binary.LittleEndian.PutUint64(id, uint64(i+1))
		body.Outputs = append(body.Outputs, &tg.TransactionOutput{Features: &tg.OutputFeatures{}, Commitment: id})
		if i < 314 {
			sig := &tg.Signature{PublicNonce: id, Signature: id}
			body.Kernels = append(body.Kernels, &tg.TransactionKernel{Hash: id, Excess: id, ExcessSig: sig})
		}
	}
	kernels := new(txhash.Peaks)
	sealTestBody(t, 38, row.Block, kernels)
	_, genesis, err := headerHashes(38, g)
	if err != nil {
		t.Fatal(err)
	}
	g.Hash = genesis[:]
	e := newEmission(38)
	for i, target := range []uint64{60_000, 60_000, 120_000, 180_000} {
		height := uint64(i + 1)
		row := f.rows[height]
		h := row.Block.Header
		h.Timestamp, h.Pow.PowAlgo = g.Timestamp+height*30, 0
		h.PrevHash = f.rows[height-1].Block.Header.Hash
		h.KernelMmrSize, h.OutputMmrSize = g.KernelMmrSize+height, g.OutputMmrSize+height
		sealTestBody(t, 38, row.Block, kernels)
		_, hash, err := headerHashes(38, h)
		if err != nil {
			t.Fatal(err)
		}
		h.Hash = hash[:]
		subsidy, err := e.at(t.Context(), height)
		if err != nil {
			t.Fatal(err)
		}
		row.Header.Reward = subsidy + height
		row.Difficulty.Timestamp, row.Difficulty.PowAlgo = h.Timestamp, 0
		row.Difficulty.Difficulty, *row.Difficulty.AdjustedDifficulty = target, target
	}
	return f
}

func TestPublicLWMAComparison(t *testing.T) {
	w, d := databases(t)
	ctx := t.Context()
	if err := w.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	prefixPeer := esmeraldaPrefix(t)
	pin := hex.EncodeToString(prefixPeer.rows[0].Block.Header.Hash)
	host := serve(t, prefixPeer)
	check := func(t *testing.T, d *db.DB, o Options, match, complete bool) (report, string) {
		t.Helper()
		o.Genesis = pin
		return checkComparison(t, d, o, match, complete, comparePinned)
	}
	c, err := nodeclient.New([]string{host})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := indexer.New(c, w).BackfillToTip(ctx, 0); err != nil {
		t.Fatal(err)
	}
	o := Options{Archive: serve(t, esmeraldaPrefix(t)), Independent: true, Network: 38, Full: true, BatchSize: 2}
	// The normal public entry point must refuse this artificial identity.
	if err := Compare(ctx, d, o, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "genesis conflicts") {
		t.Fatalf("public comparison accepted synthetic genesis: %v", err)
	}
	full, _ := check(t, d, o, true, true)
	if full.Proofs.KernelRoots != 5 || full.Proofs.BodyRoots != 5 || full.Proofs.KernelHashes != 318 || full.Proofs.InputHashes != 313 || full.Proofs.OutputHashes != 798 {
		t.Fatalf("incomplete proof counts: %+v", full.Proofs)
	}
	if !full.Qualified || full.VerifiedWork != "0668a1" || full.RawMode != "independent_lwma" || full.Recomputed["raw_lwma_targets"] != 4 {
		t.Fatalf("full replay: %+v", full)
	}
	ahead := o
	ahead.Prefetch = true
	parallel, _ := check(t, d, ahead, true, true)
	if !parallel.Qualified || parallel.Recomputed["raw_lwma_targets"] != 4 || parallel.Archive.Digest != full.Archive.Digest {
		t.Fatalf("prefetched replay: %+v", parallel)
	}
	same := o
	same.Archive, same.Independent, same.AllowSameSource = host, false, true
	diagnostic, _ := check(t, d, same, true, true)
	if diagnostic.Qualified || diagnostic.Recomputed["raw_lwma_targets"] != 4 {
		t.Fatalf("same-source replay: %+v", diagnostic)
	}
	// The archive and the frozen database can agree on the same wrong
	// work. All header, body and target comparisons still match.
	bad := esmeraldaPrefix(t)
	bad.work = []byte{0x06, 0x68, 0xa0}
	incorrect := o
	incorrect.Archive = serve(t, bad)
	if _, err := w.Pool.Exec(ctx, "UPDATE chain_state SET accumulated_work='0668a0'"); err != nil {
		t.Fatal(err)
	}
	_, text := check(t, d, incorrect, false, false)
	if !strings.Contains(text, "independent cumulative work mismatch") {
		t.Fatal("did not distinguish work from target or anchor errors")
	}
	if _, err := w.Pool.Exec(ctx, "UPDATE chain_state SET accumulated_work='0668a1'"); err != nil {
		t.Fatal(err)
	}
	o.Full, o.To, o.BatchSize = false, 3, 1
	prefix, _ := check(t, d, o, true, true)
	if prefix.Qualified || prefix.VerifiedWork != "" || prefix.RawMode != "independent_lwma" || prefix.Recomputed["raw_lwma_targets"] != 3 {
		t.Fatalf("prefix replay: %+v", prefix)
	}
	// Both sides now agree on a wrong pair, inside the consensus bounds.
	// A comparison starting at zero must reject it on a later page.
	wrong := esmeraldaPrefix(t)
	wrong.rows[3].Difficulty.Difficulty++
	(*wrong.rows[3].Difficulty.AdjustedDifficulty)++
	if _, err := w.Pool.Exec(ctx, "UPDATE blocks SET difficulty=120001, adjusted_difficulty=120001 WHERE height=3"); err != nil {
		t.Fatal(err)
	}
	o.Archive = serve(t, wrong)
	for _, full := range []bool{false, true} {
		if full {
			o.Full, o.To, o.Prefetch = true, 0, true
		}
		failed, text := check(t, d, o, false, false)
		if !strings.Contains(text, "height 3: independent LWMA raw target mismatch") || failed.Recomputed["raw_lwma_targets"] != 2 {
			t.Fatalf("expected independent rejection: %s", text)
		}
	}
	// Omitting the prefix leaves only an archive comparison. Neither
	// bounds checks nor a multiplier of one can identify this corruption.
	o.Full, o.From, o.To = false, 3, 3
	bounded, _ := check(t, d, o, true, true)
	if bounded.Qualified || bounded.RawMode != "archive_only_missing_genesis" || bounded.Recomputed["raw_lwma_targets"] != 0 {
		t.Fatalf("misleading bounded match: %+v", bounded)
	}
}

// Sparse synthetic peers serve just the identity anchor, a five-header
// lookback and one queried block. Backoff depends on the run before the
// requested interval, including the headers mined before activation.
func TestBoundedTargetReplay(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		network                uint32
		genesis                string
		height, base, adjusted uint64
	}{
		{"mainnet", 0, mainnetGenesis, 350_000, 1_200_000, 1_200_000},
		{"esmeralda", 38, esmeraldaGenesis, 860_000, 600, 19_200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			w, d := databases(t)
			if err := w.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			e := newEmission(tc.network)
			subsidy, err := e.at(ctx, tc.height)
			if err != nil {
				t.Fatal(err)
			}
			peer := func() *archive {
				f := fixture(t, "")
				f.tip, f.network = tc.height, tc.network
				f.rows[0].Header.Header.Hash, _ = hex.DecodeString(tc.genesis)
				prev := make([]byte, 32)
				for height := tc.height - maxLookback; height <= tc.height; height++ {
					row := fixture(t, "").rows[1]
					h := row.Block.Header
					h.Height, h.Timestamp, h.Version = height, 1_746_770_400+height, 2
					h.PrevHash, h.KernelMmrSize = prev, height+1000
					sealTestBody(t, tc.network, row.Block, nil)
					_, hash, err := headerHashes(tc.network, h)
					if err != nil {
						t.Fatal(err)
					}
					h.Hash, prev = hash[:], hash[:]
					row.Header.Reward = subsidy + row.Block.Body.Kernels[0].Fee
					row.Difficulty.Height, row.Difficulty.Timestamp = height, h.Timestamp
					row.Difficulty.Difficulty = tc.base
					*row.Difficulty.AdjustedDifficulty = tc.adjusted
					f.rows[height] = row
				}
				return f
			}
			good := peer()
			ref, err := reference(tc.network, good.rows[tc.height], subsidy, tc.height+999, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Publish(ctx, db.ChainState{}, []db.IndexedBlock{*ref}, nil, tc.genesis, "14"); err != nil {
				t.Fatal(err)
			}
			o := Options{Archive: serve(t, good), Network: tc.network, Independent: true, From: tc.height, To: tc.height, BatchSize: 1}
			if summary, _ := compare(t, d, o, true, true); summary.Archive.Adjusted != 1 || summary.RawMode != "archive_only_missing_genesis" || summary.Recomputed["raw_lwma_targets"] != 0 {
				t.Fatalf("bounded target coverage: %+v", summary)
			}
			if tc.network == 38 {
				missing := peer()
				delete(missing.rows, tc.height-maxLookback)
				o.Archive = serve(t, missing)
				compare(t, d, o, false, false)
				tampered := peer()
				tampered.rows[tc.height-maxLookback].Header.Header.Pow.PowAlgo = 0
				o.Archive = serve(t, tampered)
				compare(t, d, o, false, false)
			}
			wrongCount := peer()
			row := wrongCount.rows[tc.height]
			row.Block.Body.Kernels = append(row.Block.Body.Kernels, row.Block.Body.Kernels[0])
			row.Header.NumTransactions++
			o.Archive = serve(t, wrongCount)
			if _, text := compare(t, d, o, false, false); !strings.Contains(text, "MMR size") {
				t.Fatalf("missing parent MMR check: %s", text)
			}
			// Even when SQL and the archive agree, the output must still
			// reproduce the leaf in the proof-checked body.
			changedOutput := peer()
			changedOutput.rows[tc.height].Block.Body.Outputs[0].Features.Maturity = 112
			if _, err := w.Pool.Exec(ctx, "UPDATE outputs SET maturity=112"); err != nil {
				t.Fatal(err)
			}
			o.Archive = serve(t, changedOutput)
			if _, text := compare(t, d, o, false, false); !strings.Contains(text, "output hash mismatch") {
				t.Fatal("accepted output with different maturity")
			}
			if _, err := w.Pool.Exec(ctx, "UPDATE outputs SET maturity=18446744073709551615"); err != nil {
				t.Fatal(err)
			}
			// The same wrong adjusted target on both sides must fail.
			wrong := peer()
			*wrong.rows[tc.height].Difficulty.AdjustedDifficulty = tc.adjusted + 1
			if _, err := w.Pool.Exec(ctx, "UPDATE blocks SET adjusted_difficulty=adjusted_difficulty+1"); err != nil {
				t.Fatal(err)
			}
			o.Archive = serve(t, wrong)
			if _, text := compare(t, d, o, false, false); !strings.Contains(text, "adjusted target mismatch") {
				t.Fatalf("accepted bad target: %s", text)
			}
		})
	}
}

func TestReconcilePostgres(t *testing.T) {
	w, d := databases(t)
	ctx := t.Context()
	good := serve(t, fixture(t, ""))
	opts := Options{Archive: good, Network: 16, Full: true, BatchSize: 2, Independent: true}
	compare(t, d, opts, false, false) // no auto migration
	if err := w.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	compare(t, d, opts, false, false) // empty
	c, err := nodeclient.New([]string{good})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := indexer.New(c, w).BackfillToTip(ctx, 0); err != nil {
		t.Fatal(err)
	}

	full, _ := compare(t, d, opts, true, true)
	if full.RawMode != "localnet_constant" || full.Recomputed["raw_lwma_targets"] != 0 || full.Index.Digest != full.Archive.Digest || full.Index.Blocks != 5 || full.Index.Kernels != 4 || full.Index.Outputs != 4 || full.Index.Fees != "10" || full.Index.Attributed != 3 {
		t.Fatalf("bad totals: %+v", full)
	}
	explicit := opts
	explicit.Full = false
	genesis, _ := compare(t, d, explicit, true, true)
	if genesis.RawMode != "genesis_only" || genesis.Archive.Blocks != 1 || genesis.Archive.Rewards != "0" {
		t.Fatalf("genesis: %+v", genesis)
	}
	explicit.From, explicit.To = 2, 3
	bounded, _ := compare(t, d, explicit, true, true)
	if bounded.Index.Blocks != 2 {
		t.Fatal("wrong bounded interval")
	}
	explicit.From, explicit.To = 0, 4
	explicit.BatchSize = 1
	explicit.Independent = false
	explicit.AllowSameSource = true
	differentBatch, _ := compare(t, d, explicit, true, true)
	if differentBatch.Index.Digest != full.Index.Digest {
		t.Fatal("digest depends on batch size")
	}
	resume := opts
	resume.Archive = serve(t, fixture(t, "transient"))
	resume.BatchInterval = time.Millisecond
	retried, text := compare(t, d, resume, true, true)
	if retried.Retries != 2 || retried.Interval != "1ms" || retried.Archive.Digest != full.Archive.Digest || strings.Count(text, `"retries":2`) != 2 {
		t.Fatalf("lost retry evidence or double-counted partial blocks: %s", text)
	}
	for _, fault := range []string{"wrong genesis", "wrong network", "unsupported", "behind", "fork", "pruned", "work", "archive moved", "unsynced", "checkpoints", "missing adjustment", "missing block", "duplicate block", "wrong time", "changed data", "reward", "incomplete output", "incomplete kernel", "inconsistent coinbase", "transport"} {
		t.Run(fault, func(t *testing.T) {
			o := opts
			o.Archive = serve(t, fixture(t, fault))
			failed, _ := compare(t, d, o, false, false)
			if fault == "transport" && failed.Retries != 2 || fault != "transport" && failed.Retries != 0 {
				t.Fatalf("unexpected retry count: %d", failed.Retries)
			}
		})
	}
	for _, prefetch := range []bool{false, true} {
		changed := &revisionWriter{d: w, ctx: ctx}
		o := opts
		o.Prefetch = prefetch
		if err := Compare(ctx, d, o, nil, changed); err == nil || !strings.Contains(err.Error(), "checkpoint changed") || !changed.changed {
			t.Fatalf("prefetch=%t concurrent write not detected: %v", prefetch, err)
		}
	}
	edited := &revisionWriter{d: w, ctx: ctx, manual: true}
	if err := Compare(ctx, d, opts, nil, edited); err == nil || !strings.Contains(err.Error(), "rows changed") || !edited.changed {
		t.Fatalf("manual change outside revision contract not detected: %v", err)
	}
	if err := Compare(ctx, d, opts, nil, failingWriter{}); err == nil {
		t.Fatal("accepted interrupted manifest")
	}

	_, err = w.Pool.Exec(ctx, `
   UPDATE blocks SET timestamp=timestamp+1, adjusted_difficulty=3, nonce=nonce-1, reward_micro_minotari=1,pool_tag='disputed', achieved_difficulty=achieved_difficulty-1 WHERE height=1;
   UPDATE kernels SET fee=9, excess_sig_nonce='x' WHERE block_height=2;
   UPDATE outputs SET maturity=maturity-1, commitment='x',coinbase_extra='x' WHERE block_height=3;
 `)
	if err != nil {
		t.Fatal(err)
	}
	mismatch, text := compare(t, d, opts, false, true)
	if mismatch.Different != 3 || mismatch.Index.Digest == mismatch.Archive.Digest {
		t.Fatal("different heights not counted")
	}
	for _, field := range []string{"Block.timestamp", "Block.adjusted_difficulty", "Block.nonce", "Block.pool_tag", "Block.reward_micro_minotari", "Block.achieved_difficulty", "Kernels[0].fee", "Kernels[0].excess_sig_nonce", "Outputs[0].maturity", "Outputs[0].commitment", "Outputs[0].coinbase_extra"} {
		if !strings.Contains(text, field) {
			t.Errorf("missing difference for %s", field)
		}
	}
	if _, err = w.Pool.Exec(ctx, "DELETE FROM blocks WHERE height=2"); err != nil {
		t.Fatal(err)
	}
	_, text = compare(t, d, opts, false, false)
	if !strings.Contains(text, "missing_block") {
		t.Fatal("no gap report")
	}
	if _, err = w.Pool.Exec(ctx, "UPDATE chain_state SET quarantine_reason='repair'"); err != nil {
		t.Fatal(err)
	}
	compare(t, d, opts, false, false)
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

type revisionWriter struct {
	d       *db.DB
	ctx     context.Context
	changed bool
	manual  bool
}

func (w *revisionWriter) Write(b []byte) (int, error) {
	if !w.changed && bytes.Contains(b, []byte(`"type":"batch"`)) {
		statement := "UPDATE chain_state SET revision=revision+1"
		if w.manual {
			statement = "UPDATE blocks SET nonce=nonce-1 WHERE height=1"
		}
		if _, err := w.d.Pool.Exec(w.ctx, statement); err != nil {
			return 0, err
		}
		w.changed = true
	}
	return len(b), nil
}

// An interrupted import has no verified tip yet. A bounded comparison still
// checks the stored work and labels that observation separately from coverage.
func TestPendingWorkReconciliation(t *testing.T) {
	w, d := databases(t)
	ctx := t.Context()
	if err := w.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	host := serve(t, fixture(t, ""))
	c, err := nodeclient.New([]string{host})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := indexer.New(c, w).Backfill(ctx, 0, 2); err != nil {
		t.Fatal(err)
	}
	o := Options{Archive: host, Network: 16, BatchSize: 2, Independent: true, To: 2}
	_, text := compare(t, d, o, true, true)
	var info struct {
		Pending db.WorkAnchor `json:"pending_head"`
	}
	if err := json.Unmarshal([]byte(strings.SplitN(text, "\n", 2)[0]), &info); err != nil || info.Pending.Work != "14" || info.Pending.Height != 4 || len(info.Pending.Hash) != 64 {
		t.Fatalf("pending evidence %+v err %v", info, err)
	}
	o.Full = true
	o.To = 0
	compare(t, d, o, false, false)
	o.Full = false
	o.To = 2
	for _, edit := range []string{
		"UPDATE chain_state SET pending_work='15'",
		"UPDATE chain_state SET pending_work='14', pending_hash=repeat('c',64)",
	} {
		if _, err := w.Pool.Exec(ctx, edit); err != nil {
			t.Fatal(err)
		}
		_, text = compare(t, d, o, false, false)
		if !strings.Contains(text, "inconsistent cumulative work") {
			t.Fatalf("ignored pending work: %s", text)
		}
	}
	// A heavier alternative above the verified prefix can supersede the observed head.
	o.Archive = serve(t, fixture(t, "work"))
	compare(t, d, o, true, true)
}
