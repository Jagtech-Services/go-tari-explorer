package db

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// testDSN returns the Postgres connection string to run these tests against. Defaults
// to a dedicated local test database on the embedded Postgres instance used across this
// workspace (see AGENTS.md / the task's embedded-pg note) - not the shared
// tari_explorer_test database other agents/branches may be using concurrently.
// Override with TARI_EXPLORER_TEST_POSTGRES_DSN in CI or a different local setup.
func testDSN() string {
	if v := os.Getenv("TARI_EXPLORER_TEST_POSTGRES_DSN"); v != "" {
		return v
	}
	return "postgres://postgres@localhost:5433/tari_explorer_txcheck_test?sslmode=disable&host=/workspace/pg-embed/sockets"
}

// openTestDB connects to testDSN(), runs migrations, and truncates every table this
// package's tests touch so each test starts from a clean slate. Skips the test (not
// fails) if the database isn't reachable, so this suite doesn't break `go test ./...`
// runs in environments without the embedded Postgres instance available.
func openTestDB(t *testing.T) *DB {
	t.Helper()
	ctx := context.Background()

	d, err := Connect(ctx, testDSN())
	if err != nil {
		if os.Getenv("TARI_EXPLORER_TEST_POSTGRES_DSN") != "" {
			t.Fatal(err)
		}
		t.Skip("no test database configured")
	}
	t.Cleanup(d.Close)

	if err := d.Migrate(ctx); err != nil {
		t.Fatalf("db: migrate: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, `TRUNCATE TABLE kernels, outputs, block_kernels, blocks CASCADE`); err != nil {
		t.Fatalf("db: truncate: %v", err)
	}
	return d
}

// seedBlock inserts a minimal valid `blocks` row at height, satisfying the
// kernels/outputs tables' FK on blocks(height).
func seedBlock(t *testing.T, d *DB, height uint64) {
	t.Helper()
	err := d.UpsertBlock(context.Background(), Block{
		Height:            height,
		Hash:              "aa",
		PrevHash:          "bb",
		OutputMr:          []byte{},
		BlockOutputMr:     []byte{},
		KernelMr:          []byte{},
		InputMr:           []byte{},
		TotalKernelOffset: []byte{},
		TotalScriptOffset: []byte{},
		ValidatorNodeMr:   []byte{},
		PowData:           []byte{},
		PowAlgo:           "RXM",
	})
	if err != nil {
		t.Fatalf("db: seed block %d: %v", height, err)
	}
}

// seedBlockFull inserts a minimal valid `blocks` row at height like seedBlock, but
// with caller-supplied powAlgo/poolTag/difficulty - used by TestRecentBlocksStats and
// friends, which (unlike seedBlock's other callers) need to control those three
// fields to exercise the pool/algo breakdown and avg-difficulty aggregation.
func seedBlockFull(t *testing.T, d *DB, height uint64, powAlgo string, poolTag *string, difficulty uint64) {
	t.Helper()
	err := d.UpsertBlock(context.Background(), Block{
		Height:            height,
		Hash:              "aa",
		PrevHash:          "bb",
		OutputMr:          []byte{},
		BlockOutputMr:     []byte{},
		KernelMr:          []byte{},
		InputMr:           []byte{},
		TotalKernelOffset: []byte{},
		TotalScriptOffset: []byte{},
		ValidatorNodeMr:   []byte{},
		PowData:           []byte{},
		PowAlgo:           powAlgo,
		PoolTag:           poolTag,
		Difficulty:        difficulty,
	})
	if err != nil {
		t.Fatalf("db: seed block %d: %v", height, err)
	}
}

func TestReplaceKernelsForBlock_InsertsAndReplaces(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 100)

	k0 := Kernel{
		Index:              0,
		Features:           1,
		Fee:                5_000_000,
		LockHeight:         0,
		Excess:             []byte{0x01, 0x02},
		ExcessSigNonce:     bytesOf(32, 0xAA),
		ExcessSigSignature: bytesOf(32, 0xBB),
		Hash:               []byte{0x03},
	}
	k1 := Kernel{
		Index:              1,
		Features:           0,
		Fee:                1_234,
		LockHeight:         10,
		Excess:             []byte{0x04},
		ExcessSigNonce:     bytesOf(32, 0xCC),
		ExcessSigSignature: bytesOf(32, 0xDD),
		Hash:               []byte{0x05},
	}

	if err := d.ReplaceKernelsForBlock(ctx, 100, []Kernel{k0, k1}); err != nil {
		t.Fatalf("ReplaceKernelsForBlock: %v", err)
	}

	got, err := d.GetKernelsForBlock(ctx, 100)
	if err != nil {
		t.Fatalf("GetKernelsForBlock: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 kernels, got %d: %+v", len(got), got)
	}
	if got[0].Index != 0 || got[0].Fee != 5_000_000 || got[0].BlockHeight != 100 {
		t.Errorf("kernel 0 mismatch: %+v", got[0])
	}
	if got[1].Index != 1 || got[1].Fee != 1_234 || got[1].LockHeight != 10 {
		t.Errorf("kernel 1 mismatch: %+v", got[1])
	}

	// Replace with a smaller set: the old rows for this block must be gone, not
	// merged/appended - this is the whole point of delete-then-insert re-indexing.
	k2 := Kernel{
		Index:              0,
		Features:           2,
		Fee:                999,
		ExcessSigNonce:     bytesOf(32, 0xEE),
		ExcessSigSignature: bytesOf(32, 0xFF),
	}
	if err := d.ReplaceKernelsForBlock(ctx, 100, []Kernel{k2}); err != nil {
		t.Fatalf("ReplaceKernelsForBlock (replace): %v", err)
	}
	got, err = d.GetKernelsForBlock(ctx, 100)
	if err != nil {
		t.Fatalf("GetKernelsForBlock after replace: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 kernel after replace, got %d: %+v", len(got), got)
	}
	if got[0].Fee != 999 {
		t.Errorf("expected replaced kernel fee 999, got %d", got[0].Fee)
	}

	// Replacing with an empty slice must clear all rows for the block (documented
	// behavior in ReplaceKernelsForBlock's doc comment).
	if err := d.ReplaceKernelsForBlock(ctx, 100, nil); err != nil {
		t.Fatalf("ReplaceKernelsForBlock (empty): %v", err)
	}
	got, err = d.GetKernelsForBlock(ctx, 100)
	if err != nil {
		t.Fatalf("GetKernelsForBlock after clear: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("expected 0 kernels after clearing, got %d", len(got))
	}
}

func TestReplaceOutputsForBlock_InsertsAndReplaces(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 200)

	o0 := Output{
		Index:           0,
		FeaturesVersion: 0,
		OutputType:      1, // COINBASE
		Maturity:        60,
		CoinbaseExtra:   []byte("WUFJagtechE0"),
		Commitment:      bytesOf(33, 0x11),
	}
	o1 := Output{
		Index:           1,
		FeaturesVersion: 0,
		OutputType:      0, // STANDARD
		Commitment:      bytesOf(33, 0x22),
	}

	if err := d.ReplaceOutputsForBlock(ctx, 200, []Output{o0, o1}); err != nil {
		t.Fatalf("ReplaceOutputsForBlock: %v", err)
	}

	got, err := d.GetOutputsForBlock(ctx, 200)
	if err != nil {
		t.Fatalf("GetOutputsForBlock: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 outputs, got %d: %+v", len(got), got)
	}
	if got[0].OutputType != 1 || string(got[0].CoinbaseExtra) != "WUFJagtechE0" {
		t.Errorf("output 0 mismatch: %+v", got[0])
	}
	if got[1].OutputType != 0 || got[1].BlockHeight != 200 {
		t.Errorf("output 1 mismatch: %+v", got[1])
	}

	// Replace with a different set entirely.
	o2 := Output{Index: 0, OutputType: 2, Commitment: bytesOf(33, 0x33)}
	if err := d.ReplaceOutputsForBlock(ctx, 200, []Output{o2}); err != nil {
		t.Fatalf("ReplaceOutputsForBlock (replace): %v", err)
	}
	got, err = d.GetOutputsForBlock(ctx, 200)
	if err != nil {
		t.Fatalf("GetOutputsForBlock after replace: %v", err)
	}
	if len(got) != 1 || got[0].OutputType != 2 {
		t.Fatalf("expected 1 output of type 2 after replace, got %+v", got)
	}
}

func TestGetKernelsForBlock_OrderedByIndex(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 300)

	// Insert out of order; GetKernelsForBlock must still return ascending by index.
	kernels := []Kernel{
		{Index: 2, ExcessSigNonce: bytesOf(32, 0x01), ExcessSigSignature: bytesOf(32, 0x02)},
		{Index: 0, ExcessSigNonce: bytesOf(32, 0x03), ExcessSigSignature: bytesOf(32, 0x04)},
		{Index: 1, ExcessSigNonce: bytesOf(32, 0x05), ExcessSigSignature: bytesOf(32, 0x06)},
	}
	if err := d.ReplaceKernelsForBlock(ctx, 300, kernels); err != nil {
		t.Fatalf("ReplaceKernelsForBlock: %v", err)
	}
	got, err := d.GetKernelsForBlock(ctx, 300)
	if err != nil {
		t.Fatalf("GetKernelsForBlock: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 kernels, got %d", len(got))
	}
	for i, k := range got {
		if k.Index != int32(i) {
			t.Errorf("position %d: got kernel index %d, want %d", i, k.Index, i)
		}
	}
}

func TestFindKernelByExcessSigSignature(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 400)

	nonce := bytesOf(32, 0x10)
	sig := bytesOf(32, 0x20)
	if err := d.ReplaceKernelsForBlock(ctx, 400, []Kernel{
		{Index: 0, ExcessSigNonce: nonce, ExcessSigSignature: sig, Fee: 42},
	}); err != nil {
		t.Fatalf("ReplaceKernelsForBlock: %v", err)
	}

	got, err := d.FindKernelByExcessSigSignature(ctx, sig)
	if err != nil {
		t.Fatalf("FindKernelByExcessSigSignature: %v", err)
	}
	if got.BlockHeight != 400 || got.Fee != 42 {
		t.Errorf("unexpected kernel: %+v", got)
	}

	_, err = d.FindKernelByExcessSigSignature(ctx, bytesOf(32, 0xFF))
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows for unknown signature, got %v", err)
	}
}

func TestFindKernelByExcessSig(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 401)

	nonce := bytesOf(32, 0x30)
	sig := bytesOf(32, 0x40)
	if err := d.ReplaceKernelsForBlock(ctx, 401, []Kernel{
		{Index: 0, ExcessSigNonce: nonce, ExcessSigSignature: sig, Fee: 7},
	}); err != nil {
		t.Fatalf("ReplaceKernelsForBlock: %v", err)
	}

	got, err := d.FindKernelByExcessSig(ctx, nonce, sig)
	if err != nil {
		t.Fatalf("FindKernelByExcessSig: %v", err)
	}
	if got.BlockHeight != 401 || got.Fee != 7 {
		t.Errorf("unexpected kernel: %+v", got)
	}

	// Same signature scalar but wrong nonce must not match - full-signature lookup is
	// stricter than the signature-scalar-only lookup above.
	_, err = d.FindKernelByExcessSig(ctx, bytesOf(32, 0x99), sig)
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows for mismatched nonce, got %v", err)
	}
}

func TestFindOutputByCommitment(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 500)

	commitment := bytesOf(33, 0x55)
	if err := d.ReplaceOutputsForBlock(ctx, 500, []Output{
		{Index: 0, Commitment: commitment, OutputType: 1, Maturity: 60},
	}); err != nil {
		t.Fatalf("ReplaceOutputsForBlock: %v", err)
	}

	got, err := d.FindOutputByCommitment(ctx, commitment)
	if err != nil {
		t.Fatalf("FindOutputByCommitment: %v", err)
	}
	if got.BlockHeight != 500 || got.Maturity != 60 {
		t.Errorf("unexpected output: %+v", got)
	}

	_, err = d.FindOutputByCommitment(ctx, bytesOf(33, 0xAB))
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows for unknown commitment, got %v", err)
	}
}

// TestKernelsOutputs_CascadeDeleteOnBlockRemoval proves the FK ON DELETE CASCADE from
// migration 0003 actually works: deleting a block's row removes its kernels/outputs
// too, rather than leaving orphaned rows or erroring on the FK.
func TestKernelsOutputs_CascadeDeleteOnBlockRemoval(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	seedBlock(t, d, 600)

	if err := d.ReplaceKernelsForBlock(ctx, 600, []Kernel{
		{Index: 0, ExcessSigNonce: bytesOf(32, 0x01), ExcessSigSignature: bytesOf(32, 0x02)},
	}); err != nil {
		t.Fatalf("ReplaceKernelsForBlock: %v", err)
	}
	if err := d.ReplaceOutputsForBlock(ctx, 600, []Output{
		{Index: 0, Commitment: bytesOf(33, 0x03)},
	}); err != nil {
		t.Fatalf("ReplaceOutputsForBlock: %v", err)
	}

	if _, err := d.Pool.Exec(ctx, `DELETE FROM blocks WHERE height = $1`, uint64(600)); err != nil {
		t.Fatalf("delete block: %v", err)
	}

	kernels, err := d.GetKernelsForBlock(ctx, 600)
	if err != nil {
		t.Fatalf("GetKernelsForBlock after cascade: %v", err)
	}
	if len(kernels) != 0 {
		t.Fatalf("expected kernels to cascade-delete with their block, got %d", len(kernels))
	}
	outputs, err := d.GetOutputsForBlock(ctx, 600)
	if err != nil {
		t.Fatalf("GetOutputsForBlock after cascade: %v", err)
	}
	if len(outputs) != 0 {
		t.Fatalf("expected outputs to cascade-delete with their block, got %d", len(outputs))
	}
}

func TestRecentBlocksStats(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	jagtech := "WUFJagtechE0"
	other := "OtherPool"
	seedBlockFull(t, d, 700, "RXM", &jagtech, 100)
	seedBlockFull(t, d, 701, "RXM", nil, 200)
	seedBlockFull(t, d, 702, "SHA3X", &other, 300)
	seedBlockFull(t, d, 703, "SHA3X", &jagtech, 400)
	seedBlockFull(t, d, 704, "RXT", &jagtech, 500)

	mappings := []PoolTagMapping{{MatchPrefix: "WUF", CanonicalName: "Jagtech"}}
	got, err := d.RecentBlocksStats(ctx, 100, mappings)
	if err != nil {
		t.Fatalf("RecentBlocksStats: %v", err)
	}
	if got.SampleCount != 5 {
		t.Fatalf("expected sample count 5, got %d", got.SampleCount)
	}

	poolCounts := map[string]int64{}
	for _, p := range got.Pools {
		poolCounts[p.PoolTag] = p.Count
	}
	if poolCounts["Jagtech"] != 3 {
		t.Errorf("expected Jagtech count 3, got %d (%+v)", poolCounts["Jagtech"], got.Pools)
	}
	if poolCounts["unknown"] != 1 {
		t.Errorf("expected unknown count 1, got %d", poolCounts["unknown"])
	}
	if poolCounts["OtherPool"] != 1 {
		t.Errorf("expected OtherPool count 1, got %d", poolCounts["OtherPool"])
	}

	algoCounts := map[string]int64{}
	algoAvgDiff := map[string]float64{}
	for _, a := range got.Algos {
		algoCounts[a.Algo] = a.Count
		algoAvgDiff[a.Algo] = a.AvgDifficulty
	}
	if algoCounts["RXM"] != 2 || algoCounts["SHA3X"] != 2 || algoCounts["RXT"] != 1 {
		t.Errorf("unexpected algo breakdown: %+v", got.Algos)
	}
	if algoAvgDiff["RXM"] != 150.0 {
		t.Errorf("expected RXM avg difficulty 150.0, got %v", algoAvgDiff["RXM"])
	}
	if algoAvgDiff["SHA3X"] != 350.0 {
		t.Errorf("expected SHA3X avg difficulty 350.0, got %v", algoAvgDiff["SHA3X"])
	}
	if algoAvgDiff["RXT"] != 500.0 {
		t.Errorf("expected RXT avg difficulty 500.0, got %v", algoAvgDiff["RXT"])
	}
}

// TestRecentBlocksStats_PerAlgoAvgDifficultyDistinct is the core regression test for
// per-algo average difficulty: it seeds two algos with deliberately very different
// difficulty magnitudes so that an (incorrect) single global average across all blocks
// would be nowhere near either algo's true average, making a regression to the old
// global-blob behavior unmistakable.
func TestRecentBlocksStats_PerAlgoAvgDifficultyDistinct(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	// RXM: 1000, 2000, 3000 -> avg 2000.
	seedBlockFull(t, d, 900, "RXM", nil, 1000)
	seedBlockFull(t, d, 901, "RXM", nil, 2000)
	seedBlockFull(t, d, 902, "RXM", nil, 3000)
	// SHA3X: 10, 20, 30 -> avg 20.
	seedBlockFull(t, d, 903, "SHA3X", nil, 10)
	seedBlockFull(t, d, 904, "SHA3X", nil, 20)
	seedBlockFull(t, d, 905, "SHA3X", nil, 30)

	got, err := d.RecentBlocksStats(ctx, 100, nil)
	if err != nil {
		t.Fatalf("RecentBlocksStats: %v", err)
	}
	if got.SampleCount != 6 {
		t.Fatalf("expected sample count 6, got %d", got.SampleCount)
	}

	algoAvgDiff := map[string]float64{}
	for _, a := range got.Algos {
		algoAvgDiff[a.Algo] = a.AvgDifficulty
	}
	if algoAvgDiff["RXM"] != 2000.0 {
		t.Errorf("expected RXM avg difficulty 2000.0, got %v", algoAvgDiff["RXM"])
	}
	if algoAvgDiff["SHA3X"] != 20.0 {
		t.Errorf("expected SHA3X avg difficulty 20.0, got %v", algoAvgDiff["SHA3X"])
	}
}

// TestRecentBlocksStats_LimitBoundsSample proves the `limit` parameter actually
// bounds the sample to the most recent N blocks (by height descending), not the whole
// table.
func TestRecentBlocksStats_LimitBoundsSample(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	for h := uint64(800); h < 805; h++ {
		seedBlockFull(t, d, h, "RXM", nil, 10)
	}

	got, err := d.RecentBlocksStats(ctx, 3, nil)
	if err != nil {
		t.Fatalf("RecentBlocksStats: %v", err)
	}
	if got.SampleCount != 3 {
		t.Fatalf("expected sample count bounded to limit 3, got %d", got.SampleCount)
	}
}

// TestRecentBlocksStats_EmptyTable proves this degrades to a clean zero-value result
// (not an error, not a crash on e.g. AVG() over zero rows) when `blocks` is empty -
// the shape the front page sees before the indexer has written anything yet.
func TestRecentBlocksStats_EmptyTable(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	got, err := d.RecentBlocksStats(ctx, 100, nil)
	if err != nil {
		t.Fatalf("RecentBlocksStats: %v", err)
	}
	if got.SampleCount != 0 || len(got.Pools) != 0 || len(got.Algos) != 0 {
		t.Fatalf("expected zero-value stats on empty table, got %+v", got)
	}
}

func TestRecentBlocksStats_RejectsNonPositiveLimit(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	if _, err := d.RecentBlocksStats(ctx, 0, nil); err == nil {
		t.Fatal("expected error for limit 0")
	}
}

// seedBlockWithPoolTag inserts a minimal valid `blocks` row at height with poolTag set
// (nil for a NULL pool_tag), for tests exercising pool_tag-based queries that
// seedBlock's fixed "no pool tag" shape doesn't cover.
func seedBlockWithPoolTag(t *testing.T, d *DB, height uint64, poolTag *string) {
	t.Helper()
	err := d.UpsertBlock(context.Background(), Block{
		Height:            height,
		Hash:              "aa",
		PrevHash:          "bb",
		OutputMr:          []byte{},
		BlockOutputMr:     []byte{},
		KernelMr:          []byte{},
		InputMr:           []byte{},
		TotalKernelOffset: []byte{},
		TotalScriptOffset: []byte{},
		ValidatorNodeMr:   []byte{},
		PowData:           []byte{},
		PowAlgo:           "RXM",
		PoolTag:           poolTag,
	})
	if err != nil {
		t.Fatalf("db: seed block %d with pool tag: %v", height, err)
	}
}

// TestUnmappedPoolTags proves UnmappedPoolTags excludes both a pool_tag matching a
// mapping's MatchPrefix (already folded into a canonical series, so not "unmapped")
// and a NULL pool_tag (not a real pool tag at all), while including a real pool_tag
// that matches no mapping entry.
func TestUnmappedPoolTags(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	wufTag := "WUFJagtechE0"
	unmappedTag := "pool.kryptex.com"
	seedBlockWithPoolTag(t, d, 700, &wufTag)      // matches WUF mapping - must be excluded
	seedBlockWithPoolTag(t, d, 701, &unmappedTag) // real, unmapped tag - must be included
	seedBlockWithPoolTag(t, d, 702, nil)          // NULL pool_tag - must be excluded

	mappings := []PoolTagMapping{{MatchPrefix: "WUF", CanonicalName: "Jagtech"}}
	got, err := d.UnmappedPoolTags(ctx, mappings)
	if err != nil {
		t.Fatalf("UnmappedPoolTags: %v", err)
	}
	want := []string{unmappedTag}
	if len(got) != len(want) {
		t.Fatalf("UnmappedPoolTags: got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("UnmappedPoolTags[%d]: got %q, want %q", i, got[i], want[i])
		}
	}
}

// TestDifficultyBucketAvg_PerAlgoDistinct is the core regression test for per-algo
// average difficulty: it seeds two algos with deliberately very different difficulty
// magnitudes in the same bucket so that an (incorrect) single blended average across
// all four algo columns would be nowhere near either algo's true average, making a
// regression to a blended-average shape unmistakable.
func TestDifficultyBucketAvg_PerAlgoDistinct(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	// Bucket [0,999]: RXM 1000/2000 -> avg 1500; SHA3X 10/20 -> avg 15.
	seedBlockFull(t, d, 0, "RXM", nil, 1000)
	seedBlockFull(t, d, 1, "RXM", nil, 2000)
	seedBlockFull(t, d, 2, "SHA3X", nil, 10)
	seedBlockFull(t, d, 3, "SHA3X", nil, 20)

	rows, err := d.DifficultyBucketAvg(ctx, 1000, 0, 999)
	if err != nil {
		t.Fatalf("DifficultyBucketAvg: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}
	r := rows[0]
	if r.RXM == nil || *r.RXM != 1500 {
		t.Errorf("RXM = %v, want 1500", r.RXM)
	}
	if r.SHA3X == nil || *r.SHA3X != 15 {
		t.Errorf("SHA3X = %v, want 15", r.SHA3X)
	}
}

// TestDifficultyBucketAvg_ZeroBlocksIsNil proves that an algo with zero blocks in a
// bucket that otherwise has data yields a nil *float64 (SQL NULL), not a pointer to
// 0.0 - 0.0 would falsely claim "the average difficulty is actually zero", which is
// never a valid real value and is a semantically different result from "no data".
func TestDifficultyBucketAvg_ZeroBlocksIsNil(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	// Bucket [0,999]: RXM only. RXT/C29/SHA3X all have zero blocks.
	seedBlockFull(t, d, 0, "RXM", nil, 100)

	rows, err := d.DifficultyBucketAvg(ctx, 1000, 0, 999)
	if err != nil {
		t.Fatalf("DifficultyBucketAvg: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}
	r := rows[0]
	if r.RXM == nil || *r.RXM != 100 {
		t.Errorf("RXM = %v, want 100", r.RXM)
	}
	if r.C29 != nil {
		t.Errorf("C29 = %v, want nil (zero blocks for C29 in this bucket)", *r.C29)
	}
	if r.RXT != nil {
		t.Errorf("RXT = %v, want nil (zero blocks for RXT in this bucket)", *r.RXT)
	}
	if r.SHA3X != nil {
		t.Errorf("SHA3X = %v, want nil (zero blocks for SHA3X in this bucket)", *r.SHA3X)
	}
}

// bytesOf returns an n-byte slice filled with fill, for building distinct
// fixture excess-sig/commitment values without hand-writing byte literals.
func bytesOf(n int, fill byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = fill
	}
	return b
}

// seedBlockWithReward inserts a minimal valid `blocks` row at height with caller-
// supplied powAlgo/poolTag/rewardMicroMinotari - used by the reward-bucket tests below,
// which need to control those three fields to exercise the SUM-per-algo and
// SUM-per-pool aggregations.
func seedBlockWithReward(t *testing.T, d *DB, height uint64, powAlgo string, poolTag *string, rewardMicroMinotari uint64) {
	t.Helper()
	err := d.UpsertBlock(context.Background(), Block{
		Height:              height,
		Hash:                "aa",
		PrevHash:            "bb",
		OutputMr:            []byte{},
		BlockOutputMr:       []byte{},
		KernelMr:            []byte{},
		InputMr:             []byte{},
		TotalKernelOffset:   []byte{},
		TotalScriptOffset:   []byte{},
		ValidatorNodeMr:     []byte{},
		PowData:             []byte{},
		PowAlgo:             powAlgo,
		PoolTag:             poolTag,
		RewardMicroMinotari: rewardMicroMinotari,
	})
	if err != nil {
		t.Fatalf("db: seed block %d with reward: %v", height, err)
	}
}

// TestRewardBucketCountsByAlgo_PerAlgoDistinct is the core regression test for
// per-algo reward summing: it seeds two algos with deliberately distinct reward
// magnitudes in the same bucket so that an (incorrect) single blended sum across all
// four algo columns would be nowhere near either algo's true sum, making a regression
// to a blended shape unmistakable.
func TestRewardBucketCountsByAlgo_PerAlgoDistinct(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	// Bucket [0,999]: RXM 1_000_000 + 2_000_000 = 3_000_000; SHA3X 10 + 20 = 30.
	seedBlockWithReward(t, d, 0, "RXM", nil, 1_000_000)
	seedBlockWithReward(t, d, 1, "RXM", nil, 2_000_000)
	seedBlockWithReward(t, d, 2, "SHA3X", nil, 10)
	seedBlockWithReward(t, d, 3, "SHA3X", nil, 20)

	rows, err := d.RewardBucketCountsByAlgo(ctx, 1000, 0, 999)
	if err != nil {
		t.Fatalf("RewardBucketCountsByAlgo: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}
	r := rows[0]
	if r.RXM != 3_000_000 {
		t.Errorf("RXM = %d, want 3000000", r.RXM)
	}
	if r.SHA3X != 30 {
		t.Errorf("SHA3X = %d, want 30", r.SHA3X)
	}
	if r.RXT != 0 || r.C29 != 0 {
		t.Errorf("expected RXT/C29 (zero blocks) to sum to 0, got RXT=%d C29=%d", r.RXT, r.C29)
	}
}

// TestRewardBucketCountsByAlgo_ZeroRewardBlockContributesZero proves a block with
// reward_micro_minotari = 0 (unattributed/BulletProofPlus-hidden - see
// migrations/0008_reward_micro_minotari.up.sql) contributes 0 to its bucket/algo sum
// rather than being excluded from the aggregation entirely (unlike
// DifficultyBucketAvg's *float64-nil-for-zero-rows convention - this is a SUM, not an
// AVG, and a genuine 0 contributes 0 to a sum the same as any other value would).
func TestRewardBucketCountsByAlgo_ZeroRewardBlockContributesZero(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	seedBlockWithReward(t, d, 0, "RXM", nil, 0)
	seedBlockWithReward(t, d, 1, "RXM", nil, 5_000_000)

	rows, err := d.RewardBucketCountsByAlgo(ctx, 1000, 0, 999)
	if err != nil {
		t.Fatalf("RewardBucketCountsByAlgo: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}
	if rows[0].RXM != 5_000_000 {
		t.Errorf("RXM = %d, want 5000000 (0 + 5000000)", rows[0].RXM)
	}
}

// TestRewardBucketCountsByAlgo_EmptyBucketIsZero proves a bucket with zero blocks
// for every algo doesn't appear in the result at all (mirrors AlgoBucketCounts'
// GROUP BY-driven "no row for an empty bucket" behavior) - this test only seeds
// blocks outside the queried range to prove that range filtering, not aggregation,
// is what's doing the work.
func TestRewardBucketCountsByAlgo_EmptyBucketIsZero(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	seedBlockWithReward(t, d, 5000, "RXM", nil, 1_000_000) // outside the queried range

	rows, err := d.RewardBucketCountsByAlgo(ctx, 1000, 0, 999)
	if err != nil {
		t.Fatalf("RewardBucketCountsByAlgo: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("expected 0 rows for an empty queried range, got %d: %+v", len(rows), rows)
	}
}

// TestRewardBucketCountsByAlgo_RejectsZeroBucketSize proves bucketSize == 0 is
// rejected up front, matching AlgoBucketCounts' own validation.
func TestRewardBucketCountsByAlgo_RejectsZeroBucketSize(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	if _, err := d.RewardBucketCountsByAlgo(ctx, 0, 0, 999); err == nil {
		t.Fatal("expected error for bucket size 0")
	}
}

// TestRewardBucketCountsByPool_SumsPerMappedPool proves the WUF-family folding
// mechanism (see PoolTagMapping's doc comment) works identically for reward sums as
// it does for pool-share block counts: multiple distinct WUF-prefixed pool_tag values
// must be summed together into one "Jagtech" series.
func TestRewardBucketCountsByPool_SumsPerMappedPool(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	e0, s1 := "WUFJagtechE0", "WUFJagtechS1"
	other := "OtherPool"
	seedBlockWithReward(t, d, 0, "RXM", &e0, 1_000_000)
	seedBlockWithReward(t, d, 1, "RXM", &s1, 2_000_000)
	seedBlockWithReward(t, d, 2, "RXM", &other, 3_000_000)
	seedBlockWithReward(t, d, 3, "RXM", nil, 4_000_000) // unknown

	mappings := []PoolTagMapping{{MatchPrefix: "WUF", CanonicalName: "Jagtech"}}
	rows, err := d.RewardBucketCountsByPool(ctx, 1000, 0, 999, 8, mappings)
	if err != nil {
		t.Fatalf("RewardBucketCountsByPool: %v", err)
	}
	byPool := map[string]uint64{}
	for _, r := range rows {
		byPool[r.PoolTag] = r.Reward
	}
	if byPool["Jagtech"] != 3_000_000 {
		t.Errorf("Jagtech = %d, want 3000000 (1000000+2000000)", byPool["Jagtech"])
	}
	if byPool["OtherPool"] != 3_000_000 {
		t.Errorf("OtherPool = %d, want 3000000", byPool["OtherPool"])
	}
	if byPool["unknown"] != 4_000_000 {
		t.Errorf("unknown = %d, want 4000000", byPool["unknown"])
	}
}

// TestRewardBucketCountsByPool_TopNFoldsIntoOther proves a pool that doesn't make the
// topN cut (ranked by block COUNT, matching PoolShareBucketCounts' own ranking metric
// - see RewardBucketCountsByPool's doc comment on why) has its reward folded into the
// "other" series rather than dropped or kept as its own series.
func TestRewardBucketCountsByPool_TopNFoldsIntoOther(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	big, small := "BigPool", "SmallPool"
	// BigPool: 3 blocks (wins topN=1 by count). SmallPool: 1 block, folds into "other".
	seedBlockWithReward(t, d, 0, "RXM", &big, 1_000_000)
	seedBlockWithReward(t, d, 1, "RXM", &big, 1_000_000)
	seedBlockWithReward(t, d, 2, "RXM", &big, 1_000_000)
	seedBlockWithReward(t, d, 3, "RXM", &small, 500_000)

	rows, err := d.RewardBucketCountsByPool(ctx, 1000, 0, 999, 1, nil)
	if err != nil {
		t.Fatalf("RewardBucketCountsByPool: %v", err)
	}
	byPool := map[string]uint64{}
	for _, r := range rows {
		byPool[r.PoolTag] = r.Reward
	}
	if byPool["BigPool"] != 3_000_000 {
		t.Errorf("BigPool = %d, want 3000000", byPool["BigPool"])
	}
	if byPool["other"] != 500_000 {
		t.Errorf("other = %d, want 500000 (SmallPool folded in)", byPool["other"])
	}
	if _, ok := byPool["SmallPool"]; ok {
		t.Errorf("SmallPool must not appear as its own series once folded into other, got %+v", byPool)
	}
}

// TestRewardBucketCountsByPool_RejectsInvalidArgs mirrors
// PoolShareBucketCounts' own validation of bucketSize/topN.
func TestRewardBucketCountsByPool_RejectsInvalidArgs(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	if _, err := d.RewardBucketCountsByPool(ctx, 0, 0, 999, 8, nil); err == nil {
		t.Fatal("expected error for bucket size 0")
	}
	if _, err := d.RewardBucketCountsByPool(ctx, 1000, 0, 999, -1, nil); err == nil {
		t.Fatal("expected error for negative topN")
	}
}
