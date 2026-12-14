package repair

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"math"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

type fixture struct {
	rows       []nodeclient.VerifiedBlock
	err        error
	duringRead func()
}

func (f fixture) ListHeaders(context.Context, uint64, uint64) ([]*tg.BlockHeaderResponse, error) {
	if f.duringRead != nil {
		f.duringRead()
	}
	var headers []*tg.BlockHeaderResponse
	for _, r := range f.rows {
		headers = append(headers, r.Header)
	}
	return headers, f.err
}
func (f fixture) GetVerifiedRange(context.Context, uint64, uint64) ([]nodeclient.VerifiedBlock, error) {
	if f.duringRead != nil {
		f.duringRead()
	}
	return f.rows, f.err
}

func value(n uint64) *uint64 { return &n }

func sample(h uint64) nodeclient.VerifiedBlock {
	header := &tg.BlockHeader{Height: h, Hash: bytes.Repeat([]byte{byte(h)}, 32), Timestamp: 10 + h, Pow: &tg.ProofOfWork{PowAlgo: 1}}
	return nodeclient.VerifiedBlock{
		Header:     &tg.BlockHeaderResponse{Header: header, Reward: 18462800098, Difficulty: math.MaxUint64},
		Difficulty: &tg.NetworkDifficultyResponse{Height: h, Difficulty: 100, AdjustedDifficulty: value(200), PowAlgo: 1, Timestamp: header.Timestamp},
	}
}
func target(h uint64) db.RepairTarget {
	v := sample(h)
	return db.RepairTarget{Height: h, Hash: hex.EncodeToString(v.Header.Header.Hash), Timestamp: 10 + h, Algo: 1, Difficulty: 100}
}

func TestHeaderMeasurements(t *testing.T) {
	// The header reward includes fees even for hidden, split or missing output promises.
	row := sample(2)
	for _, f := range []Field{Reward, Achieved, Adjusted} {
		rows := []db.RepairTarget{target(2)}
		peer := fixture{rows: []nodeclient.VerifiedBlock{row}}
		if err := observe(t.Context(), peer, f, rows); err != nil {
			t.Fatal(err)
		}
		got := rows[0]
		if f == Reward && got.Reward != 18462800098 || f == Achieved && *got.Achieved != math.MaxUint64 || f == Adjusted && *got.Adjusted != 200 {
			t.Fatalf("%s: %+v", f, got)
		}
	}
}

func TestRejectInvalidObservation(t *testing.T) {
	cases := []struct {
		field Field
		name  string
		edit  func(*nodeclient.VerifiedBlock)
	}{
		{Reward, "no header", func(r *nodeclient.VerifiedBlock) { r.Header = nil }},
		{Reward, "wrong hash", func(r *nodeclient.VerifiedBlock) { r.Header.Header.Hash[0]++ }},
		{Reward, "missing reward", func(r *nodeclient.VerifiedBlock) { r.Header.Reward = 0 }},
		{Achieved, "wrong height", func(r *nodeclient.VerifiedBlock) { r.Header.Header.Height++ }},
		{Achieved, "absent score", func(r *nodeclient.VerifiedBlock) { r.Header.Difficulty = 0 }},
		{Achieved, "sub-target score", func(r *nodeclient.VerifiedBlock) { r.Header.Difficulty = 99 }},
		{Achieved, "malformed hash", func(r *nodeclient.VerifiedBlock) { r.Header.Header.Hash = []byte{1} }},
		{Adjusted, "missing response", func(r *nodeclient.VerifiedBlock) { r.Difficulty = nil }},
		{Adjusted, "missing target", func(r *nodeclient.VerifiedBlock) { r.Difficulty.AdjustedDifficulty = nil }},
		{Adjusted, "zero target", func(r *nodeclient.VerifiedBlock) { r.Difficulty.AdjustedDifficulty = value(0) }},
		{Adjusted, "different base", func(r *nodeclient.VerifiedBlock) { r.Difficulty.Difficulty++ }},
		{Adjusted, "different height", func(r *nodeclient.VerifiedBlock) { r.Difficulty.Height++ }},
		{Adjusted, "different time", func(r *nodeclient.VerifiedBlock) { r.Difficulty.Timestamp++ }},
		{Adjusted, "different algo", func(r *nodeclient.VerifiedBlock) { r.Difficulty.PowAlgo++ }},
		{Adjusted, "target above score", func(r *nodeclient.VerifiedBlock) { r.Header.Difficulty = 199 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := sample(1)
			tc.edit(&v)
			peer := fixture{rows: []nodeclient.VerifiedBlock{v}}
			if err := observe(t.Context(), peer, tc.field, []db.RepairTarget{target(1)}); err == nil {
				t.Fatal("invalid measurement accepted")
			}
		})
	}
}

func TestRejectIncompleteOrDuplicatedResponse(t *testing.T) {
	for _, field := range []Field{Reward, Adjusted, Achieved} {
		for _, peer := range []fixture{
			{err: errors.New("read interrupted")},
			{rows: []nodeclient.VerifiedBlock{sample(1)}},
			{rows: []nodeclient.VerifiedBlock{sample(1), sample(1)}},
			{rows: []nodeclient.VerifiedBlock{sample(1), sample(2), sample(3)}},
		} {
			if err := observe(t.Context(), peer, field, []db.RepairTarget{target(1), target(2)}); err == nil {
				t.Errorf("%s accepted incomplete or duplicate headers", field)
			}
		}
	}
}

func TestGenesisIsExplicit(t *testing.T) {
	v := sample(0)
	v.Header.Reward = 0
	v.Header.Difficulty = 1
	v.Difficulty = nil
	rows := []db.RepairTarget{target(0)}
	rows[0].Difficulty = 0
	for _, f := range []Field{Adjusted, Achieved, Reward} {
		if err := observe(t.Context(), fixture{rows: []nodeclient.VerifiedBlock{v}}, f, rows); err != nil {
			t.Fatal(err)
		}
	}
	if rows[0].Adjusted != nil || rows[0].Reward != 0 || *rows[0].Achieved != 1 {
		t.Fatalf("bad genesis %+v", rows)
	}
}

func TestRangeAndDryRunFormatting(t *testing.T) {
	for _, field := range []Field{Reward, Adjusted, Achieved, PoolTag} {
		for _, arg := range []string{"-batch-size=0", "-batch-size=1001", "-batch-size=18446744073709551615", "unexpected"} {
			if err := run(t.Context(), field, []string{arg}); err == nil {
				t.Errorf("%s accepted %q", field, arg)
			}
		}
	}
	s := db.ChainState{Initialized: true, Start: 5, Height: 6}
	if checkRange(s, 5, 6) != nil || checkRange(s, 6, 5) == nil || checkRange(s, 4, 5) == nil || checkRange(s, 5, 7) == nil {
		t.Fatal("unexpected range validation")
	}
	s.Quarantined = true
	if checkRange(s, 5, 6) == nil || checkRange(db.ChainState{}, 0, 0) == nil {
		t.Fatal("untrusted checkpoint allowed")
	}
	b := target(5)
	b.Adjusted = value(0)
	label := "JagtechE0 "
	b.PoolTag = &label
	if display(PoolTag, b) != `"JagtechE0 "` || display(Adjusted, b) != "0" || display(Achieved, b) != "NULL" {
		t.Fatal("dry-run formatting lost null or whitespace")
	}
}
