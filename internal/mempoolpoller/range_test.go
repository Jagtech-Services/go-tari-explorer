package mempoolpoller

import (
	"math"
	"testing"

	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// Bad samples must leave a gap. Truncating an unsigned value can produce
// either a negative count or a convincing but incorrect zero.
func TestSnapshotStorageBounds(t *testing.T) {
	d := openTestDB(t)
	f := &fakeStatsFetcher{}
	p := New(f, d)
	for _, bad := range []*tari.MempoolStatsResponse{
		nil,
		{UnconfirmedTxs: math.MaxInt32 + 1},
		{ReorgTxs: 1 << 32},
		{UnconfirmedWeight: math.MaxInt64 + 1},
	} {
		f.resp = bad
		if err := p.Tick(t.Context()); err == nil {
			t.Errorf("accepted missing or unrepresentable sample %v", bad)
		}
	}
	f.resp = &tari.MempoolStatsResponse{UnconfirmedTxs: math.MaxInt32, ReorgTxs: math.MaxInt32, UnconfirmedWeight: math.MaxInt64}
	if err := p.Tick(t.Context()); err != nil {
		t.Fatal(err)
	}
	rows, err := d.ListMempoolSnapshots(t.Context(), nil, nil)
	if err != nil || len(rows) != 1 || rows[0].UnconfirmedTxs != math.MaxInt32 || rows[0].ReorgTxs != math.MaxInt32 || rows[0].UnconfirmedWeight != math.MaxInt64 {
		t.Fatalf("unexpected stored samples %+v: %v", rows, err)
	}
}
