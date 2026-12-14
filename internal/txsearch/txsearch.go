// Package txsearch looks up mined transaction identifiers in PostgreSQL and
// falls back to a live Tari node after an index miss. Only the separate
// CheckTransactionState call checks for pending transactions.
//
// A 64-byte query is a full kernel signature (public nonce and scalar).
// A 32-byte query may be an indexed scalar, output commitment or payment
// reference. After all indexed lookups miss, the live checks cover unspent
// commitments and payment references. A single live match is marked partial
// when the other RPC failed. A miss describes only the sources consulted.
package txsearch

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

// Kind identifies what a successful Result matched.
type Kind string

const (
	KindKernel           Kind = "kernel"
	KindOutput           Kind = "output"
	KindPaymentReference Kind = "payment_reference"
)

// Source identifies whether a Result came from the local Postgres index or a live
// GRPC call to the base node.
type Source string

const (
	SourceIndexed Source = "indexed"
	SourceLive    Source = "live"
)

// Result distinguishes a miss from a positive match with incomplete
// coverage of the other live query type.
type Result struct {
	Query       string
	Found       bool
	Partial     bool
	Kind        Kind
	Source      Source
	BlockHeight uint64
	BlockHash   string // Hex creation hash for live or payment lookups.

	Kernel           *db.Kernel
	Output           *db.Output
	PaymentReference *tari_generated.PaymentReferenceResponse
	// Only positive indexed spends establish a spend. A missing spend does
	// not attest to current membership in the node’s UTXO set.
	SpendStatus string
}

// DBSearcher is the subset of *internal/db.DB's methods txsearch needs for the
// indexed-lookup path. Satisfied by *db.DB; declared here (rather than imported as a
// concrete type) so tests can substitute a fake without a real Postgres connection.
type DBSearcher interface {
	FindKernelByExcessSigSignature(ctx context.Context, sig []byte) (db.Kernel, error)
	FindKernelByExcessSig(ctx context.Context, nonce, sig []byte) (db.Kernel, error)
	FindOutputByCommitment(ctx context.Context, commitment []byte) (db.Output, error)
	FindPaymentByReference(ctx context.Context, ref []byte) (db.IndexedPayment, error)
}

// NodeSearcher is the subset of *internal/nodeclient.Client's methods txsearch needs
// for the live-GRPC-fallback path. Satisfied by *nodeclient.Client; declared here so
// tests can substitute a bufconn-backed fake instead of dialing a real base node.
type NodeSearcher interface {
	SearchKernels(ctx context.Context, signatures []*tari_generated.Signature) ([]*tari_generated.HistoricalBlock, error)
	SearchUtxos(ctx context.Context, commitments [][]byte) ([]*tari_generated.HistoricalBlock, error)
	SearchPaymentReferences(ctx context.Context, paymentReferenceHex []string) ([]*tari_generated.PaymentReferenceResponse, error)
	TransactionState(ctx context.Context, excessSig *tari_generated.Signature) (*tari_generated.TransactionStateResponse, error)
}

// Searcher bundles the indexed-DB and live-node dependencies Search/CheckTransactionState
// need.
type Searcher struct {
	DB   DBSearcher
	Node NodeSearcher
}

// New constructs a Searcher.
func New(dbSearcher DBSearcher, nodeSearcher NodeSearcher) *Searcher {
	return &Searcher{DB: dbSearcher, Node: nodeSearcher}
}

// decodeQuery strips a leading "0x"/"0X" prefix and hex-decodes the rest.
func decodeQuery(query string) ([]byte, error) {
	q := strings.TrimSpace(query)
	if strings.HasPrefix(q, "0x") || strings.HasPrefix(q, "0X") {
		q = q[2:]
	}
	return hex.DecodeString(q)
}

var ErrAmbiguous = errors.New("txsearch: ambiguous result")

// ValidQuery reports whether a hex query has a supported binary shape.
func ValidQuery(q string) bool {
	if len(q) > 130 {
		return false
	}
	b, err := decodeQuery(q)
	return err == nil && (len(b) == 32 || len(b) == 64)
}

// ValidSignature accepts only the complete nonce followed by its scalar.
func ValidSignature(q string) bool {
	if len(q) > 130 {
		return false
	}
	b, err := decodeQuery(q)
	return err == nil && len(b) == 64
}

// Search treats malformed identifiers as misses. Public handlers should
// use ValidQuery before calling it. Lookup failures, contradictory evidence
// and ambiguous matches return errors.
func (s *Searcher) Search(ctx context.Context, query string) (Result, error) {
	notFound := Result{Query: query}

	raw, err := decodeQuery(query)
	if err != nil {
		return notFound, nil
	}

	switch len(raw) {
	case 32:
		return s.search32(ctx, query, raw)
	case 64:
		return s.search64(ctx, query, raw)
	default:
		return notFound, nil
	}
}

// search32 handles a 32-byte query: kernel-signature-scalar, commitment, or payment
// reference, per the package doc.
func (s *Searcher) search32(ctx context.Context, query string, raw []byte) (Result, error) {
	if s.DB != nil {
		k, kErr := s.DB.FindKernelByExcessSigSignature(ctx, raw)
		if kErr != nil && !errors.Is(kErr, pgx.ErrNoRows) {
			return Result{}, fmt.Errorf("txsearch: find kernel by signature: %w", kErr)
		}
		o, oErr := s.DB.FindOutputByCommitment(ctx, raw)
		if oErr != nil && !errors.Is(oErr, pgx.ErrNoRows) {
			return Result{}, fmt.Errorf("txsearch: find output by commitment: %w", oErr)
		}
		p, pErr := s.DB.FindPaymentByReference(ctx, raw)
		if pErr != nil && !errors.Is(pErr, pgx.ErrNoRows) {
			return Result{}, fmt.Errorf("txsearch: find indexed payment: %w", pErr)
		}
		switch {
		case kErr == nil && oErr == nil || pErr == nil && (kErr == nil || oErr == nil):
			return Result{}, ErrAmbiguous
		case pErr == nil:
			return indexedPayment(query, raw, p)
		case kErr == nil:
			return Result{Query: query, Found: true, Kind: KindKernel, Source: SourceIndexed, BlockHeight: k.BlockHeight, Kernel: &k}, nil
		case oErr == nil:
			return Result{Query: query, Found: true, Kind: KindOutput, Source: SourceIndexed, BlockHeight: o.BlockHeight, Output: &o}, nil
		}
	}
	if s.Node == nil {
		return Result{Query: query}, nil
	}

	// Reserve half the initial lookup budget for payment references in
	// case SearchUtxos stalls.
	utxoCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		utxoCtx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		defer cancel()
	}
	blocks, utxoErr := s.Node.SearchUtxos(utxoCtx, [][]byte{raw})
	key := hex.EncodeToString(raw)
	refs, refErr := s.Node.SearchPaymentReferences(ctx, []string{key})
	if utxoErr != nil {
		blocks = nil
	}
	if refErr != nil {
		refs = nil
	}
	if len(blocks) > 1 || len(refs) > 1 {
		return Result{}, ErrAmbiguous
	}
	if len(refs) == 1 && !validReference(key, refs[0]) {
		return Result{}, errors.New("txsearch: invalid payment reference")
	}
	if len(blocks) == 1 {
		hit, err := liveResult(query, raw, KindOutput, blocks)
		if err != nil {
			return Result{}, err
		}
		if len(refs) == 1 {
			return Result{}, ErrAmbiguous
		}
		hit.Partial = refErr != nil
		return hit, nil
	}
	if len(refs) == 1 {
		ref := refs[0]
		return Result{Query: query, Found: true, Partial: utxoErr != nil, Kind: KindPaymentReference, Source: SourceLive,
			BlockHeight: ref.GetBlockHeight(), BlockHash: hex.EncodeToString(ref.GetBlockHash()), PaymentReference: ref, SpendStatus: liveSpend(ref.IsSpent)}, nil
	}
	if err := errors.Join(utxoErr, refErr); err != nil {
		return Result{}, fmt.Errorf("txsearch: incomplete live lookup: %w", err)
	}
	return Result{Query: query}, nil
}

func liveSpend(spent bool) string {
	if spent {
		return "spent"
	}
	return "unspent"
}

func indexedPayment(query string, raw []byte, p db.IndexedPayment) (Result, error) {
	key := hex.EncodeToString(raw)
	ref := &tari_generated.PaymentReferenceResponse{
		PaymentReferenceHex: key, BlockHeight: p.Height, BlockHash: p.Hash, MinedTimestamp: p.Timestamp,
		OutputHash: p.OutputHash, Commitment: p.Commitment, MinValuePromise: p.Minimum,
	}
	state := "not_observed"
	if p.Burned {
		state = "burned"
	}
	if p.SpentHeight != nil {
		if p.Burned || p.SpentTimestamp == nil {
			return Result{}, db.ErrStaleChain
		}
		ref.IsSpent = true
		ref.SpentHeight = *p.SpentHeight
		ref.SpentBlockHash = p.SpentHash
		ref.SpentTimestamp = *p.SpentTimestamp
		state = "spent"
	}
	if !validReference(key, ref) {
		return Result{}, db.ErrStaleChain
	}
	return Result{Query: query, Found: true, Kind: KindPaymentReference, Source: SourceIndexed,
		BlockHeight: p.Height, BlockHash: hex.EncodeToString(p.Hash), PaymentReference: ref, SpendStatus: state}, nil
}

// search64 handles a 64-byte query: a full (public_nonce || signature) Signature, per
// the package doc.
func (s *Searcher) search64(ctx context.Context, query string, raw []byte) (Result, error) {
	nonce, sig := raw[:32], raw[32:]

	if s.DB != nil {
		if k, err := s.DB.FindKernelByExcessSig(ctx, nonce, sig); err == nil {
			return Result{Query: query, Found: true, Kind: KindKernel, Source: SourceIndexed, BlockHeight: k.BlockHeight, Kernel: &k}, nil
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return Result{}, fmt.Errorf("txsearch: find kernel by excess sig: %w", err)
		}
	}

	if s.Node != nil {
		signature := &tari_generated.Signature{PublicNonce: nonce, Signature: sig}
		blocks, err := s.Node.SearchKernels(ctx, []*tari_generated.Signature{signature})
		if err != nil {
			return Result{}, fmt.Errorf("txsearch: live kernel lookup: %w", err)
		}
		if len(blocks) > 0 {
			return liveResult(query, raw, KindKernel, blocks)
		}
	}

	return Result{Query: query}, nil
}

// liveResult builds a Result from a live SearchKernels/SearchUtxos hit.
func liveResult(query string, raw []byte, kind Kind, blocks []*tari_generated.HistoricalBlock) (Result, error) {
	if len(blocks) != 1 {
		return Result{}, ErrAmbiguous
	}
	block := blocks[0].GetBlock()
	header := block.GetHeader()
	if !liveHeader(header) || block.GetBody() == nil {
		return Result{}, errors.New("txsearch: incomplete block reference")
	}
	matches := matchingChildren(block.Body, raw, kind)
	if matches == 0 {
		return Result{}, errors.New("txsearch: returned block does not contain the requested identifier")
	}
	if matches > 1 {
		return Result{}, ErrAmbiguous
	}
	return Result{
		Query:       query,
		Found:       true,
		Kind:        kind,
		Source:      SourceLive,
		BlockHeight: header.GetHeight(),
		BlockHash:   hex.EncodeToString(header.GetHash()),
	}, nil
}

// TransactionStateResult is the human-facing outcome of CheckTransactionState.
type TransactionStateResult struct {
	Query string
	State string // "MEMPOOL" | "MINED" | "UNKNOWN" | "NOT_STORED"
}

// stateLabels maps the raw TransactionLocation enum to the human labels the block
// detail/search pages render. Kept as an explicit table (rather than relying on the
// proto's own String()) so this package's rendering isn't silently affected by a
// future proto-generated name change.
var stateLabels = map[tari_generated.TransactionLocation]string{
	tari_generated.TransactionLocation_UNKNOWN:    "UNKNOWN",
	tari_generated.TransactionLocation_MEMPOOL:    "MEMPOOL",
	tari_generated.TransactionLocation_MINED:      "MINED",
	tari_generated.TransactionLocation_NOT_STORED: "NOT_STORED",
}

// CheckTransactionState calls the base node's live TransactionState RPC for
// excessSigHex (expected to be a 128-char hex string: 32-byte public_nonce + 32-byte
// signature, concatenated - the same shape search64 above expects). This is always a
// live call, never answered from the Postgres index - see the package doc for why.
func (s *Searcher) CheckTransactionState(ctx context.Context, excessSigHex string) (TransactionStateResult, error) {
	raw, err := decodeQuery(excessSigHex)
	if err != nil {
		return TransactionStateResult{}, fmt.Errorf("txsearch: excess_sig is not valid hex: %w", err)
	}
	if len(raw) != 64 {
		return TransactionStateResult{}, fmt.Errorf("txsearch: excess_sig must be 64 bytes (128 hex chars: public_nonce+signature), got %d bytes", len(raw))
	}
	if s.Node == nil {
		return TransactionStateResult{}, fmt.Errorf("txsearch: no node client configured")
	}

	signature := &tari_generated.Signature{PublicNonce: raw[:32], Signature: raw[32:]}
	resp, err := s.Node.TransactionState(ctx, signature)
	if err != nil {
		return TransactionStateResult{}, fmt.Errorf("txsearch: transaction state: %w", err)
	}

	if resp == nil {
		return TransactionStateResult{}, errors.New("txsearch: missing transaction state")
	}
	label, ok := stateLabels[resp.GetResult()]
	if !ok {
		// UNKNOWN is a real on-wire observation (enum 0).
		return TransactionStateResult{}, errors.New("txsearch: unsupported transaction state")
	}
	return TransactionStateResult{Query: excessSigHex, State: label}, nil
}
