package repair

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

type pagedSource struct {
	fixture
	calls        [][2]uint64
	broken, stop uint64
}

func (p *pagedSource) GetVerifiedRange(_ context.Context, first, last uint64) ([]nodeclient.VerifiedBlock, error) {
	p.calls = append(p.calls, [2]uint64{first, last})
	if last-first >= 20 {
		return nil, errors.New("body budget exceeded")
	}
	if first == p.stop {
		return nil, context.DeadlineExceeded
	}
	var rows []nodeclient.VerifiedBlock
	for h := first; h <= last; h++ {
		row := sample(h)
		row.Header.Header.PrevHash = sample(h - 1).Header.Header.Hash
		if h == p.broken {
			row.Header.Header.PrevHash[0]++
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func TestAdjustedBoundedPages(t *testing.T) {
	for _, mode := range []string{"complete", "broken boundary", "last timeout"} {
		t.Run(mode, func(t *testing.T) {
			src := &pagedSource{}
			var rows []db.RepairTarget
			for h := uint64(1); h <= 43; h++ {
				rows = append(rows, target(h))
			}
			want := [][2]uint64{{1, 20}, {21, 40}, {41, 43}}
			if mode == "broken boundary" {
				src.broken = 21
				want = want[:2]
			}
			if mode == "last timeout" {
				src.stop = 41
			}
			err := observe(t.Context(), src, Adjusted, rows)
			if !slices.Equal(src.calls, want) {
				t.Fatalf("body requests %v, want %v", src.calls, want)
			}
			if mode != "complete" {
				if err == nil {
					t.Fatalf("accepted %s", mode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range rows {
				if v.Adjusted == nil || *v.Adjusted != 200 {
					t.Fatalf("incomplete repair at %d", v.Height)
				}
			}
		})
	}
}
