package db

import (
	"context"
	"testing"
)

// seedBlockWithAchievedDifficulty inserts a minimal valid `blocks` row at height with
// caller-supplied powAlgo/difficulty/achievedDifficulty (and an explicit hash, since
// cmd/backfill-achieved-difficulty's HashesForHeightRange lookup needs a real value to
// round-trip) - mirrors adjusted_difficulty_test.go's seedBlockWithAdjustedDifficulty
// shape, adding this feature's one extra field those callers don't need.
func seedBlockWithAchievedDifficulty(t *testing.T, d *DB, height uint64, hash string, powAlgo string, difficulty uint64, achievedDifficulty *uint64) {
	t.Helper()
	err := d.UpsertBlock(context.Background(), Block{
		Height:             height,
		Hash:               hash,
		PrevHash:           "bb",
		OutputMr:           []byte{},
		BlockOutputMr:      []byte{},
		KernelMr:           []byte{},
		InputMr:            []byte{},
		TotalKernelOffset:  []byte{},
		TotalScriptOffset:  []byte{},
		ValidatorNodeMr:    []byte{},
		PowData:            []byte{},
		PowAlgo:            powAlgo,
		Difficulty:         difficulty,
		AchievedDifficulty: achievedDifficulty,
	})
	if err != nil {
		t.Fatalf("db: seed block %d: %v", height, err)
	}
}

// TestUpsertBlock_AchievedDifficultyRoundTrips_Nil proves a block upserted without an
// AchievedDifficulty (nil) round-trips through GetBlock as nil - NULL in Postgres, not
// a coerced 0 - matching this column's nullable-vs-zero-meaningful convention (see
// migrations/0011_achieved_difficulty.up.sql).
func TestUpsertBlock_AchievedDifficultyRoundTrips_Nil(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	seedBlockWithAchievedDifficulty(t, d, 1500, "aa", "RXM", 1000, nil)

	got, err := d.GetBlock(ctx, 1500)
	if err != nil {
		t.Fatalf("GetBlock: %v", err)
	}
	if got.AchievedDifficulty != nil {
		t.Errorf("AchievedDifficulty = %v, want nil (not yet captured)", *got.AchievedDifficulty)
	}
}

// TestUpsertBlock_AchievedDifficultyRoundTrips_RealValue proves a block upserted with
// a real (non-nil) AchievedDifficulty round-trips through GetBlock with that exact
// value, including the case where it legitimately exceeds both Difficulty and
// AdjustedDifficulty (the real "margin cleared" scenario this feature exists to
// surface - see the Esmeralda height 961162 example in the migration's doc comment).
func TestUpsertBlock_AchievedDifficultyRoundTrips_RealValue(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	achieved := uint64(193_350)
	seedBlockWithAchievedDifficulty(t, d, 1501, "bb", "RXT", 50_835, &achieved)

	got, err := d.GetBlock(ctx, 1501)
	if err != nil {
		t.Fatalf("GetBlock: %v", err)
	}
	if got.AchievedDifficulty == nil {
		t.Fatal("AchievedDifficulty = nil, want 193350")
	}
	if *got.AchievedDifficulty != 193_350 {
		t.Errorf("AchievedDifficulty = %d, want 193350", *got.AchievedDifficulty)
	}
	if got.Difficulty != 50_835 {
		t.Errorf("Difficulty = %d, want 50835 (raw must stay independent of achieved)", got.Difficulty)
	}
}

func TestUpsertBlock_AchievedDifficultyUpsertOverwrites(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()

	first := uint64(111)
	seedBlockWithAchievedDifficulty(t, d, 1502, "cc", "C29", 1_000, &first)

	second := uint64(222)
	seedBlockWithAchievedDifficulty(t, d, 1502, "cc", "C29", 1_000, &second)

	got, err := d.GetBlock(ctx, 1502)
	if err != nil {
		t.Fatalf("GetBlock: %v", err)
	}
	if got.AchievedDifficulty == nil || *got.AchievedDifficulty != 222 {
		t.Fatalf("expected AchievedDifficulty to be overwritten to 222, got %+v", got.AchievedDifficulty)
	}

	// An unavailable same-hash observation must preserve the known value.
	seedBlockWithAchievedDifficulty(t, d, 1502, "cc", "C29", 1_000, nil)
	got, err = d.GetBlock(ctx, 1502)
	if err != nil {
		t.Fatalf("GetBlock (after unavailable observation): %v", err)
	}
	if got.AchievedDifficulty == nil || *got.AchievedDifficulty != 222 {
		t.Errorf("lost verified same-hash value: %v", got.AchievedDifficulty)
	}
}
