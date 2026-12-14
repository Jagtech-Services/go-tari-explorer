package server

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

func TestMempoolHistoryBounds(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 123456789, time.UTC)
	parse := func(q string) (mempoolHistoryParams, error) {
		return parseMempoolHistoryParams(httptest.NewRequest("GET", "/mempool/history?"+q, nil), now)
	}
	for _, query := range []string{"", "to=2026-01-02T00:00:00.123456Z", "from=2026-01-01T23:45:00.123456Z", "to=2026-01-02T02:00:00.123456%2B02:00"} {
		p, err := parse(query)
		if err != nil || !p.To.Equal(now.Truncate(time.Microsecond)) || p.To.Sub(p.From) != 15*time.Minute {
			t.Errorf("%s: %+v %v", query, p, err)
		}
	}
	for _, query := range []string{"from=oops", "from=2026-01-02T00:00:00Z&from=2026-01-01T23:45:00Z", "to=2026-01-02T00:00:00.1234567Z", "from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z", "from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00.000001Z"} {
		if _, err := parse(query); err == nil {
			t.Errorf("accepted invalid query %q", query)
		}
	}
}

func TestMempoolHistoryRoutes(t *testing.T) {
	d := openTestDB(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, `TRUNCATE mempool_snapshots`); err != nil {
		t.Fatal(err)
	}
	s, err := New(d, nil, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := s.Handler()
	const query = "?from=2026-01-01T00:00:00.9Z&to=2026-01-01T00:00:01Z"
	empty := chartRequest(t, handler, "/mempool/history"+query, 200)
	if !strings.Contains(empty.Body.String(), "No snapshots") {
		t.Error("missing empty history message")
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, us := range []int{500000, 1_000_000, 900000, 900001, 1_000_001} {
		if err := d.InsertMempoolSnapshot(ctx, db.MempoolSnapshot{SnapshotTime: base.Add(time.Duration(us) * time.Microsecond), UnconfirmedTxs: int32(us), UnconfirmedWeight: 1_234_567_890, ReorgTxs: 7}); err != nil {
			t.Fatal(err)
		}
	}
	page := checkChartPair(t, handler, "/mempool/history", query)
	if !strings.Contains(page, "3 snapshots") || !strings.Contains(page, `00:00:00.900001</th><td>900001</td><td>1234567890</td><td>7</td>`) || strings.Index(page, "<td>900000</td>") > strings.Index(page, "<td>1000000</td>") {
		t.Error("wrong snapshot times, units or order")
	}
	_, err = d.Pool.Exec(ctx, `INSERT INTO mempool_snapshots(snapshot_time,unconfirmed_txs,unconfirmed_weight,reorg_txs) SELECT '2026-01-01T00:00:01Z',0,0,0 FROM generate_series(1,1001)`)
	if err != nil {
		t.Fatal(err)
	}
	chartRequest(t, handler, "/mempool/history.png"+query, 400)
}

func TestMempoolSubsecondPoints(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 500, time.UTC)
	points := mempoolSnapshotPoints([]db.MempoolSnapshot{{SnapshotTime: start}, {SnapshotTime: start.Add(time.Microsecond), UnconfirmedWeight: 500, UnconfirmedTxs: 0}})
	if points[0].X != 0 || points[1].X != 1 || len(points[1].Series) != 3 || points[1].Series["Unconfirmed weight"] != 500 {
		t.Errorf("points %+v", points)
	}
}

type mempoolNode struct {
	tari_generated.UnimplementedBaseNodeServer
	denyList bool
}

func (n mempoolNode) GetMempoolStats(context.Context, *tari_generated.Empty) (*tari_generated.MempoolStatsResponse, error) {
	if !n.denyList {
		return nil, status.Error(codes.Unavailable, "stats unavailable")
	}
	return &tari_generated.MempoolStatsResponse{UnconfirmedTxs: 15, ReorgTxs: 2, UnconfirmedWeight: 1234567}, nil
}

func (n mempoolNode) GetMempoolTransactions(_ *tari_generated.GetMempoolTransactionsRequest, stream tari_generated.BaseNode_GetMempoolTransactionsServer) error {
	if n.denyList {
		return status.Error(codes.PermissionDenied, "transactions unavailable")
	}
	return stream.Send(&tari_generated.GetMempoolTransactionsResponse{Transaction: &tari_generated.Transaction{Body: &tari_generated.AggregateBody{Kernels: []*tari_generated.TransactionKernel{
		{Fee: 1000000, ExcessSig: &tari_generated.Signature{PublicNonce: bytes.Repeat([]byte{0xa}, 32), Signature: bytes.Repeat([]byte{0xb}, 32)}}, {Fee: 42},
	}}}})
}

func TestMempoolIndependentNodeFailures(t *testing.T) {
	for _, denyList := range []bool{true, false} {
		node, closeNode := startFakeNodeServer(t, mempoolNode{denyList: denyList})
		t.Cleanup(closeNode)
		s, err := New(nil, nil, "", nil, node)
		if err != nil {
			t.Fatal(err)
		}
		page := chartRequest(t, s.Handler(), "/mempool", 200).Body.String()
		if denyList {
			if !strings.Contains(page, "unable to load pending transactions") || !strings.Contains(page, "1,234,567") {
				t.Error("permission denied hid available stats")
			}
		} else {
			sig := strings.Repeat("0a", 32) + strings.Repeat("0b", 32)
			if !strings.Contains(page, "unable to load mempool stats") || !strings.Contains(page, "1.000042 XTM") || !strings.Contains(page, "/tx-state?excess_sig="+sig) {
				t.Error("stats error hid pending transaction details")
			}
		}
	}
}

func TestMempoolFeeOverflow(t *testing.T) {
	tx := &tari_generated.Transaction{Body: &tari_generated.AggregateBody{Kernels: []*tari_generated.TransactionKernel{{Fee: ^uint64(0)}, {Fee: 2}}}}
	if rows := toMempoolTxViews([]*tari_generated.Transaction{tx}); rows[0].FeeXTM != "n/a" {
		t.Errorf("fee wrapped: %+v", rows)
	}
}
