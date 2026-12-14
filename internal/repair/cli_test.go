package repair

import (
	"context"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
)

type repairServer struct {
	tg.UnimplementedBaseNodeServer
}

func (repairServer) GetVersion(context.Context, *tg.Empty) (*tg.BaseNodeGetVersionResponse, error) {
	return &tg.BaseNodeGetVersionResponse{Network: 16}, nil
}
func (repairServer) GetTipInfo(context.Context, *tg.Empty) (*tg.TipInfoResponse, error) {
	return &tg.TipInfoResponse{Metadata: &tg.MetaData{BestBlockHeight: 2, BestBlockHash: sample(2).Header.Header.Hash, AccumulatedDifficulty: []byte{10}}}, nil
}

func wireHeader(h uint64) *tg.BlockHeaderResponse {
	r := sample(h).Header
	r.Header.PrevHash = sample(max(h, 1) - 1).Header.Header.Hash
	if h == 0 {
		r.Reward = 0
	}
	return r
}
func (repairServer) ListHeaders(req *tg.ListHeadersRequest, stream tg.BaseNode_ListHeadersServer) error {
	for i := range req.NumHeaders {
		if err := stream.Send(wireHeader(req.FromHeight + i)); err != nil {
			return err
		}
	}
	return nil
}
func (repairServer) GetBlocks(req *tg.GetBlocksRequest, stream tg.BaseNode_GetBlocksServer) error {
	for _, h := range req.Heights {
		b := &tg.Block{Header: wireHeader(h).Header, Body: &tg.AggregateBody{}}
		if err := stream.Send(&tg.HistoricalBlock{Block: b}); err != nil {
			return err
		}
	}
	return nil
}
func (repairServer) GetNetworkDifficulty(req *tg.HeightRequest, stream tg.BaseNode_GetNetworkDifficultyServer) error {
	for h := req.StartHeight; h <= req.EndHeight; h++ {
		if err := stream.Send(sample(h).Difficulty); err != nil {
			return err
		}
	}
	return nil
}

func TestRepairCommandsOverGRPC(t *testing.T) {
	d := openDB(t)
	ctx := t.Context()
	var schema string
	if err := d.Pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(schema, "repair_") {
		t.Fatal("unexpected test schema")
	}
	dsn := os.Getenv("TARI_EXPLORER_REWARDS_TEST_POSTGRES_DSN")
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema
	}
	t.Setenv("TARI_EXPLORER_POSTGRES_DSN", dsn)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	tg.RegisterBaseNodeServer(server, repairServer{})
	go server.Serve(listener)
	defer server.Stop()
	hosts := "-base-node-grpc-hosts=" + listener.Addr().String()
	if err := run(ctx, Reward, []string{hosts}); err == nil {
		t.Fatal("unsynced peer accepted without explicit LocalNet opt-in")
	}
	for _, f := range []Field{Reward, Adjusted, Achieved, PoolTag} {
		args := []string{"-batch-size=1"}
		if f != PoolTag {
			args = append(args, hosts, "-allow-unsynced-localnet")
		}
		if f == Adjusted {
			for _, timeout := range []string{"0s", "-1s", "31s"} {
				if err := run(ctx, f, append(args, "-dry-run", "-archive-timeout="+timeout)); err == nil {
					t.Fatalf("accepted archive timeout %s", timeout)
				}
			}
			args = append(args, "-archive-timeout=20s")
		}
		rev := state(t, d).Revision
		if err := run(ctx, f, append(args, "-dry-run")); err != nil {
			t.Fatal(err)
		}
		if state(t, d).Revision != rev {
			t.Fatal("dry run wrote data")
		}
		if err := run(ctx, f, args); err != nil {
			t.Fatal(err)
		}
		if state(t, d).Revision != rev+2 {
			t.Fatalf("%s: expected exactly two batches", f)
		}
		if err := run(ctx, f, append(args, "-from=1", "-to=2")); err != nil {
			t.Fatal(err)
		}
		if state(t, d).Revision != rev+2 {
			t.Fatal("idempotent replay wrote data")
		}
	}
	if err := run(ctx, PoolTag, []string{"-from=0"}); err == nil {
		t.Fatal("accepted uncovered genesis")
	}
	if err := run(ctx, PoolTag, []string{"-to=3"}); err == nil {
		t.Fatal("accepted unseen height")
	}
}
