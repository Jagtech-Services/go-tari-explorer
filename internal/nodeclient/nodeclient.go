// Package nodeclient wraps go-tari-grpc-lib/v3's generated Tari base-node GRPC client
// with support for a LIST of base-node host:port targets and basic failover.
//
// go-tari-grpc-lib's nodeGRPC package (see nodeGRPC/client.go) is intentionally a thin,
// single-connection, package-level-global wrapper: InitNodeGRPC(addr) dials exactly one
// connection into an unexported package variable, and every subsequent call
// (GetTipInfo, GetBlockByHeight, ...) reaches for that same global. That's fine for a
// short-lived CLI that only ever talks to one node, but it is unsafe for an explorer that
// needs to poll N base-nodes for redundancy: a second InitNodeGRPC call from a different
// goroutine/host would silently repoint the global connection out from under any
// in-flight call.
//
// Rather than fight that global (there's no exported per-connection variant, and adding
// one would mean patching a dependency this repo doesn't own), Client here dials its own
// *grpc.ClientConn per configured host and calls the generated
// tari_generated.NewBaseNodeClient(conn) directly - the same generated client type
// nodeGRPC itself uses internally, just constructed per-host instead of off a shared
// global. This keeps go-tari-grpc-lib as the single source of truth for the generated
// protobuf/gRPC stubs while making multi-host polling safe.
package nodeclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Client owns per-host connections. Independent live calls retry transport errors.
// Canonical writes use Candidates and pin all reads for a range to one peer.
type Client struct {
	// Configure these before starting any goroutines. Network is the numeric
	// Tari network byte (MainNet is zero). Test-only sync exemptions require
	// both explicit opt-in and a verified LocalNet version response.
	ExpectedNetwork       *uint32
	AllowUnsyncedLocalNet bool
	// ArchiveTimeout applies only to a pinned candidate's GetVerifiedRange.
	// Zero preserves the ordinary deadline. Probes and live RPCs ignore it.
	ArchiveTimeout time.Duration
	borrowed       bool
	genesis        string
	genesisSource  func(context.Context) (string, error)
	live           []liveCheck
	mu             sync.Mutex
	hosts          []string
	conns          []*grpc.ClientConn // lazily dialed, index-aligned with hosts
	current        int                // index into hosts/conns to try first on the next call
	opts           []grpc.DialOption  // extra dial options applied to every dial, appended after the default transport credentials
}

// New constructs a Client for the given list of "host:port" base-node GRPC targets.
// Connections are dialed lazily (on first use per host), not eagerly in New, so
// constructing a Client never blocks or fails even if a host is currently unreachable.
//
// opts is an optional set of extra grpc.DialOption values appended to every dial,
// after the default insecure transport credentials. Production callers don't need it
// (zero opts gives the original dial behavior); it exists so tests can point a real
// Client at an in-process bufconn-backed fake server via
// grpc.WithContextDialer(...), exercising the actual withFailover/dial code path
// instead of mocking it away.
func New(hosts []string, opts ...grpc.DialOption) (*Client, error) {
	if len(hosts) == 0 {
		return nil, fmt.Errorf("nodeclient: at least one base-node GRPC host is required")
	}
	return &Client{
		hosts: hosts,
		conns: make([]*grpc.ClientConn, len(hosts)),
		opts:  opts,
	}, nil
}

// Close tears down every dialed connection. Safe to call even if some hosts were never
// dialed.
func (c *Client) Close() error {
	if c.borrowed {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	for i, conn := range c.conns {
		if conn == nil {
			continue
		}
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		c.conns[i] = nil
	}
	return firstErr
}

// connAt lazily dials the connection for hosts[i] if it hasn't been dialed yet.
func (c *Client) connAt(i int) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns[i] != nil {
		return c.conns[i], nil
	}
	dialOpts := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, c.opts...)
	conn, err := grpc.NewClient(c.hosts[i], dialOpts...)
	if err != nil {
		return nil, err
	}
	c.conns[i] = conn
	return conn, nil
}

// nextIndex advances the failover cursor and returns the new current index.
func (c *Client) nextIndex(from int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = (from + 1) % len(c.hosts)
	return c.current
}

// startIndex returns the index to try first for a new call.
func (c *Client) startIndex() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

// withFailover runs fn against each configured host in turn, starting from the current
// failover cursor and wrapping around, until one succeeds or every host has been tried.
// On success, the cursor is left pointing at the host that worked so subsequent calls
// prefer it first. On total failure, the returned error wraps every per-host error seen.
func withFailover[T any](c *Client, ctx context.Context, fn func(ctx context.Context, client tari_generated.BaseNodeClient) (T, error)) (T, error) {
	return withBudgets(c, ctx, attemptTimeout, totalTimeout, fn)
}

func withBudgets[T any](c *Client, ctx context.Context, perHost, total time.Duration, fn func(context.Context, tari_generated.BaseNodeClient) (T, error)) (T, error) {
	return withPeerPolicy(c, ctx, perHost, total, fn, nil)
}

// A pruned node can still return a positive match, but may have discarded
// history (including spent payment references). On a clean empty stream try
// remaining hosts within the same deadline. A miss on an unpruned node, or
// clean misses on every pruned node, is scoped to the peers consulted.
func withHistoricalSearch[T any](c *Client, ctx context.Context, fn func(context.Context, tari_generated.BaseNodeClient) ([]T, error)) ([]T, error) {
	return withPeerPolicy(c, ctx, attemptTimeout, totalTimeout, fn, func(rows []T) bool { return len(rows) == 0 })
}

func withPeerPolicy[T any](c *Client, ctx context.Context, perHost, total time.Duration, fn func(context.Context, tari_generated.BaseNodeClient) (T, error), empty func(T) bool) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, total)
	defer cancel()
	deadline, _ := ctx.Deadline()
	start := c.startIndex()
	var errs []error
	var prunedMiss bool
	for attempt := 0; attempt < len(c.hosts); attempt++ {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		idx := (start + attempt) % len(c.hosts)
		conn, err := c.connAt(idx)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: dial: %w", c.hosts[idx], err))
			c.nextIndex(idx)
			continue
		}
		// Reserve time for other hosts even when a caller provides a tighter budget.
		budget := min(perHost, time.Until(deadline)/time.Duration(len(c.hosts)-attempt))
		attemptCtx, stop := context.WithTimeout(ctx, budget)
		var result T
		pruned, err := c.checkLive(attemptCtx, idx, conn)
		if err == nil {
			result, err = fn(attemptCtx, tari_generated.NewBaseNodeClient(conn))
		}
		if cause := attemptCtx.Err(); cause != nil {
			err = errors.Join(cause, err)
		}
		stop()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", c.hosts[idx], err))
			c.nextIndex(idx)
			continue
		}
		if pruned && empty != nil && empty(result) {
			prunedMiss = true
			continue
		}
		c.mu.Lock()
		c.current = idx
		c.mu.Unlock()
		return result, nil
	}
	if prunedMiss {
		if len(errs) == 0 {
			return zero, nil
		}
		// A pruned miss cannot hide a failure at another potential archive.
		return zero, fmt.Errorf("nodeclient: incomplete historical search: %w", errors.Join(errs...))
	}
	return zero, fmt.Errorf("nodeclient: all %d host(s) failed: %w", len(c.hosts), errors.Join(errs...))
}

const (
	attemptTimeout = 2 * time.Second
	totalTimeout   = 5 * time.Second
	// DefaultArchiveTimeout and MaxArchiveTimeout bound an entire verified
	// body page including its corresponding headers and target measurements.
	DefaultArchiveTimeout = attemptTimeout
	MaxArchiveTimeout     = 30 * time.Second
)

// GetTipInfo wraps the GetTipInfo GRPC call with failover across configured hosts.
func (c *Client) GetTipInfo(ctx context.Context) (*tari_generated.TipInfoResponse, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) (*tari_generated.TipInfoResponse, error) {
		return client.GetTipInfo(ctx, &tari_generated.Empty{})
	})
}

// GetBlockByHeight verifies the exact requested set and returns it in ascending
// order. A short clean EOF is a failed attempt, just like a stream error.
func (c *Client) GetBlockByHeight(ctx context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.Block, error) {
		return blocks(ctx, client, heights)
	})
}

// GetNetworkDifficulty returns network difficulty info for every height in
// [fromHeight, toHeight] (inclusive), via the GetNetworkDifficulty streaming RPC
// (HeightRequest.StartHeight/EndHeight - see that type's doc comment: "If
// start_height and end_height are set and > 0, they take precedence, otherwise
// from_tip is used"), with failover across configured hosts. Pass fromHeight ==
// toHeight for a single height (the pre-existing call shape); the response slice is
// not guaranteed to have one entry per requested height (a node may omit a height it
// has no data for), so callers should index by each response's own GetHeight() rather
// than assume positional alignment with the requested range.
func (c *Client) GetNetworkDifficulty(ctx context.Context, fromHeight, toHeight uint64) ([]*tari_generated.NetworkDifficultyResponse, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.NetworkDifficultyResponse, error) {
		return networkDifficulty(ctx, client, fromHeight, toHeight)
	})
}

// SearchKernels looks for historical blocks containing a kernel matching one of the
// given excess signatures, with failover across configured hosts. This is a live
// chain query (not backed by this repo's Postgres index) - used as the fallback path
// when a search query isn't found in the locally indexed `kernels` table, e.g. for a
// transaction that hasn't been (re)indexed yet.
func (c *Client) SearchKernels(ctx context.Context, signatures []*tari_generated.Signature) ([]*tari_generated.HistoricalBlock, error) {
	return withHistoricalSearch(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.HistoricalBlock, error) {
		stream, err := client.SearchKernels(ctx, &tari_generated.SearchKernelsRequest{Signatures: signatures})
		if err != nil {
			return nil, err
		}
		return readSearchStream(stream.Recv, len(signatures))
	})
}

// SearchUtxos looks for historical blocks containing an output matching one of the
// given commitments, with failover across configured hosts. Same live-chain-query
// rationale as SearchKernels above.
func (c *Client) SearchUtxos(ctx context.Context, commitments [][]byte) ([]*tari_generated.HistoricalBlock, error) {
	return withHistoricalSearch(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.HistoricalBlock, error) {
		stream, err := client.SearchUtxos(ctx, &tari_generated.SearchUtxosRequest{Commitments: commitments})
		if err != nil {
			return nil, err
		}
		return readSearchStream(stream.Recv, len(commitments))
	})
}

// For a single query two hits already prove ambiguity. Stop there even
// when the peer keeps streaming. A single hit is usable only after clean EOF.
// Bound batched requests by count and cumulative protobuf bytes as well.
func readSearchStream[T proto.Message](recv func() (T, error), keys int) ([]T, error) {
	var rows []T
	remaining := 16 << 20
	for {
		row, err := recv()
		if err == io.EOF {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		remaining -= proto.Size(row)
		if remaining < 0 || len(rows) >= 1000 {
			return nil, errors.New("nodeclient: search exceeds response limit")
		}
		rows = append(rows, row)
		if keys == 1 && len(rows) == 2 {
			return rows, nil
		}
	}
}

// SearchPaymentReferences looks for outputs matching one of the given 64-char-hex
// payment references, with failover across configured hosts. This is Tari's own
// dedicated payment-reference lookup RPC, distinct from the generic kernel/UTXO
// search above - see tari_generated.PaymentReferenceResponse for the richer per-match
// detail it returns (mined/spent height, timestamps, commitment).
func (c *Client) SearchPaymentReferences(ctx context.Context, paymentReferenceHex []string) ([]*tari_generated.PaymentReferenceResponse, error) {
	return withHistoricalSearch(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.PaymentReferenceResponse, error) {
		stream, err := client.SearchPaymentReferences(ctx, &tari_generated.SearchPaymentReferencesRequest{
			PaymentReferenceHex: paymentReferenceHex,
			IncludeSpent:        true,
		})
		if err != nil {
			return nil, err
		}
		return readSearchStream(stream.Recv, len(paymentReferenceHex))
	})
}

// TransactionState calls the base node's live TransactionState RPC for a single
// excess signature, with failover across configured hosts. This is deliberately not
// answered from this repo's Postgres index: mempool-vs-mined status can change between
// polls, so "check right now" only means something against the live node.
func (c *Client) TransactionState(ctx context.Context, excessSig *tari_generated.Signature) (*tari_generated.TransactionStateResponse, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) (*tari_generated.TransactionStateResponse, error) {
		return client.TransactionState(ctx, &tari_generated.TransactionStateRequest{ExcessSig: excessSig})
	})
}

const (
	maxPendingTransactions = 1000
	maxPendingBytes        = 16 << 20
)

// GetMempoolTransactions returns a complete live snapshot or an error. There
// is no RPC pagination. Bound the number and encoded size of transactions per
// attempt and never present a partial stream as the full pending set.
func (c *Client) GetMempoolTransactions(ctx context.Context) ([]*tari_generated.Transaction, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.Transaction, error) {
		stream, err := client.GetMempoolTransactions(ctx, &tari_generated.GetMempoolTransactionsRequest{})
		if err != nil {
			return nil, err
		}
		var out []*tari_generated.Transaction
		remaining := maxPendingBytes
		for {
			resp, err := stream.Recv()
			if err != nil {
				if err == io.EOF {
					return out, nil
				}
				return nil, err
			}
			tx := resp.GetTransaction()
			// A valid Tari pending transaction must have a body and at least
			// one kernel. Reject the entire stream on a malformed item.
			if len(tx.GetBody().GetKernels()) == 0 {
				return nil, errors.New("nodeclient: missing pending transaction body or kernels")
			}
			remaining -= proto.Size(tx)
			if len(out) >= maxPendingTransactions || remaining < 0 {
				return nil, errors.New("nodeclient: mempool exceeds display limit")
			}
			out = append(out, tx)
		}
	})
}

// GetNewBlockTemplate returns the base node's current block template for algo - the
// forward-looking NEXT block that algo would need to mine, including the target
// difficulty and reward a miner on that algo faces right now - with failover across
// configured hosts. This is deliberately a live GRPC call, not answered from this
// repo's Postgres index: unlike internal/difficultypoller (which reads the difficulty
// already stamped on the most recently INDEXED block for an algo, i.e. a block that
// already exists), the template difficulty is the target for a block that hasn't been
// mined yet, and only the live daemon knows it.
//
// MaxWeight is passed as 0: the proto comment on NewBlockTemplateRequest.max_weight
// ("This field should be moved to optional once optional keyword is standard") implies
// 0 is the zero-value/unset sentinel rather than a real "zero-weight" cap, and no
// existing caller in this codebase (or in go-tari-grpc-lib's own cmd/blockWinners) sets
// a non-zero max_weight - this repo only reads target_difficulty/reward/height off the
// response, it never actually mines/submits the returned block body, so a template's
// weight limit doesn't matter for our purposes either way.
func (c *Client) GetNewBlockTemplate(ctx context.Context, algo tari_generated.PowAlgo_PowAlgos) (*tari_generated.NewBlockTemplateResponse, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) (*tari_generated.NewBlockTemplateResponse, error) {
		return client.GetNewBlockTemplate(ctx, &tari_generated.NewBlockTemplateRequest{
			Algo:      &tari_generated.PowAlgo{PowAlgo: algo},
			MaxWeight: 0,
		})
	})
}

// GetHeaderByHash returns the block header response for a single 32-byte block hash,
// with failover across configured hosts. The returned BlockHeaderResponse.Difficulty
// is set server-side from acc_data.achieved_difficulty (see
// applications/minotari_node/src/grpc/base_node_grpc_server.rs's get_header_by_hash
// handler and base_layer/node_components/src/blocks/block_header_accumulated_data.rs's
// doc comment on AccumulatedBlockData's achieved_difficulty field) - the REAL amount
// of proof-of-work a miner actually produced for that specific block, verified and
// stored by the node at block-acceptance time, as opposed to blocks.difficulty/
// blocks.adjusted_difficulty (both targets a block's PoW merely had to clear). This
// is a unary RPC (unlike most of this file's streaming calls): GetHeaderByHashRequest
// carries just the one `Hash []byte` field (see tari_generated.GetHeaderByHashRequest),
// and BlockHeaderResponse.Difficulty is a plain (non-optional) uint64 - a failed call
// (wrong/unknown hash, host unreachable after exhausting failover, etc.) surfaces as
// a returned error rather than a present-but-zero field, so callers distinguishing
// "not captured" from "really zero" must do so based on the error, not the response.
func (c *Client) GetHeaderByHash(ctx context.Context, hash []byte) (*tari_generated.BlockHeaderResponse, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) (*tari_generated.BlockHeaderResponse, error) {
		return client.GetHeaderByHash(ctx, &tari_generated.GetHeaderByHashRequest{Hash: hash})
	})
}

// GetMempoolStats returns the base node's current aggregate mempool statistics -
// unconfirmed transaction count, reorg transaction count, and total unconfirmed
// weight - with failover across configured hosts. Unlike GetMempoolTransactions above,
// this is a single unary call: the base node computes the aggregate server-side rather
// than requiring the caller to drain and sum the full transaction stream, which is why
// this is the RPC internal/mempoolpoller polls on an interval rather than
// GetMempoolTransactions.
func (c *Client) GetMempoolStats(ctx context.Context) (*tari_generated.MempoolStatsResponse, error) {
	return withFailover(c, ctx, func(ctx context.Context, client tari_generated.BaseNodeClient) (*tari_generated.MempoolStatsResponse, error) {
		return client.GetMempoolStats(ctx, &tari_generated.Empty{})
	})
}
