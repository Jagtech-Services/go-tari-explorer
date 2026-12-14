package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	scalar  = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	fullSig = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" + scalar
)

func liveJSON(t *testing.T, h http.Handler, path string, code int) *httptest.ResponseRecorder {
	t.Helper()
	rec := getRoute(t, h, path, code)
	assertJSONContentType(t, rec)
	if !json.Valid(rec.Body.Bytes()) {
		t.Fatalf("expected JSON for %s", path)
	}
	if code >= 400 {
		v := decodeJSON[map[string]string](t, rec)
		if len(v) != 1 || v["error"] == "" || strings.Contains(v["error"], "private diagnostic") {
			t.Fatalf("unexpected error %q", rec.Body.String())
		}
	}
	return rec
}

func liveServer(t *testing.T, d *db.DB, search *txsearch.Searcher, fake tari.BaseNodeServer) *Server {
	t.Helper()
	s, err := New(d, nil, "", search, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fake != nil {
		node, cleanup := startFakeNodeServer(t, fake)
		t.Cleanup(cleanup)
		s.Node = node
		if d != nil {
			s.Search = txsearch.New(d, node)
		} else {
			s.Search = txsearch.New(nil, node)
		}
	}
	return s
}

func TestLiveAPIInvalidAndUnavailable(t *testing.T) {
	for _, path := range []string{
		"/api/search", "/api/search?q=xyz", "/api/search?q=" + scalar + "&q=" + scalar,
		"/api/search?q=0x0X" + scalar, "/api/search?q=%GG", "/api/tx-state", "/api/tx-state?excess_sig=" + scalar,
		"/api/tx-state?excess_sig=" + fullSig + "&excess_sig=" + fullSig,
		"/api/mempool/history?from=bad", "/api/mempool/history?to=2026-01-01T00:00:00.0000001Z",
		"/api/mempool/history?to=2026-01-01T00:00:00.1234560001Z",
		"/api/mempool/history?from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z",
		"/api/mempool/history?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00.000001Z",
	} {
		liveJSON(t, liveServer(t, nil, nil, nil).Handler(), path, 400)
	}
	for _, path := range []string{"/api/search?q=" + scalar, "/api/tx-state?excess_sig=" + fullSig, "/api/mempool", "/api/mempool/history"} {
		liveJSON(t, liveServer(t, nil, nil, nil).Handler(), path, 503)
	}
}

func TestLiveAPISharesHTMLBudget(t *testing.T) {
	s := liveServer(t, nil, nil, nil)
	s.searchRateLimiter = newIPRateLimiter(0, 1)
	h := s.Handler()
	getRoute(t, h, "/search", 200)
	for _, path := range []string{"/api/search", "/api/tx-state", "/api/mempool", "/api/mempool/history"} {
		rec := liveJSON(t, h, path, 429)
		if rec.Header().Get("Retry-After") != "1" || rec.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("throttle headers: %v", rec.Header())
		}
	}
}

func TestLiveAPISearchIndexedCoverage(t *testing.T) {
	d := openTestDB(t)
	raw, _ := hex.DecodeString(fullSig)
	commitment := bytes.Repeat([]byte{0x41}, 32)
	block := db.IndexedBlock{
		Block:   db.Block{Height: 17, Hash: strings.Repeat("ab", 32), PowAlgo: "RXM", KernelCount: 1, OutputCount: 1},
		Kernels: []db.Kernel{{ExcessSigNonce: raw[:32], ExcessSigSignature: raw[32:], Fee: 1<<53 + 1}},
		Outputs: []db.Output{{Commitment: commitment, Maturity: math.MaxUint64}},
	}
	if err := d.Publish(t.Context(), db.ChainState{}, []db.IndexedBlock{block}, nil, strings.Repeat("01", 32), "01"); err != nil {
		t.Fatal(err)
	}
	h := liveServer(t, d, txsearch.New(d, nil), nil).Handler()
	for _, q := range []string{scalar, "0X" + fullSig, hex.EncodeToString(commitment)} {
		rec := liveJSON(t, h, "/api/search?q="+q, 200)
		hit := decodeJSON[apiSearchResult](t, rec)
		if !hit.Found || !hit.IndexedOnly || hit.TxStateURL != "" || hit.Partial || hit.BlockURL != "/api/blocks/17" || hit.BlockHeightExact == nil || *hit.BlockHeightExact != 17 || hit.ObservedAt.IsZero() || hit.IndexVerifiedAt == nil || hit.IndexStatus != "verified" || rec.Header().Get("X-Index-Start") != "17" || rec.Header().Get("X-Index-Height") != "17" {
			t.Fatalf("unexpected coverage %s", rec.Body.String())
		}
		if q == hex.EncodeToString(commitment) {
			if hit.Kind != "output" || hit.Output == nil || hit.Output.MaturityExact != math.MaxUint64 {
				t.Fatalf("output %s", rec.Body.String())
			}
		} else if hit.Kind != "kernel" || hit.Kernel == nil || hit.Kernel.FeeExact != 1<<53+1 {
			t.Fatalf("kernel %s", rec.Body.String())
		}
	}
	withNode := liveServer(t, d, nil, liveRPC{}).Handler()
	for _, q := range []string{fullSig, scalar} {
		hit := decodeJSON[apiSearchResult](t, liveJSON(t, withNode, "/api/search?q="+q, 200))
		if !hit.Found || hit.Source != "indexed" || hit.TxStateURL != "/api/tx-state?excess_sig="+fullSig {
			t.Fatalf("indexed match lost live status link: %+v", hit)
		}
	}
	output := decodeJSON[apiSearchResult](t, liveJSON(t, withNode, "/api/search?q="+hex.EncodeToString(commitment), 200))
	if output.TxStateURL != "" {
		t.Fatal("linked a commitment as a signature")
	}
	if _, err := d.Pool.Exec(t.Context(), `UPDATE chain_state SET verified_at=now()-interval '5 minutes'`); err != nil {
		t.Fatal(err)
	}
	miss := decodeJSON[apiSearchResult](t, liveJSON(t, h, "/api/search?q="+strings.Repeat("ac", 32), 200))
	if miss.Found || !miss.IndexedOnly || miss.IndexStatus != "stale" || miss.BlockHeight != nil || miss.BlockURL != "" {
		t.Errorf("incorrect miss: %+v", miss)
	}
	st, err := d.ChainState(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = d.Quarantine(t.Context(), st, "private diagnostic"); err != nil {
		t.Fatal(err)
	}
	liveJSON(t, h, "/api/search?q="+fullSig, 503)
}

func TestLiveAPISearchDuplicateIdentifiers(t *testing.T) {
	d := openTestDB(t)
	b := db.Block{Height: 10, Hash: "fixture", PowAlgo: "RXM"}
	raw, _ := hex.DecodeString(fullSig)
	k := db.Kernel{ExcessSigNonce: raw[:32], ExcessSigSignature: raw[32:]}
	other := k
	other.Index = 1
	other.ExcessSigNonce = bytes.Repeat([]byte{0x33}, 32)
	if err := publishChildren(t.Context(), d, b, []db.Kernel{k, other}, nil); err != nil {
		t.Fatal(err)
	}
	h := liveServer(t, d, txsearch.New(d, nil), nil).Handler()
	liveJSON(t, h, "/api/search?q="+scalar, 409)
	liveJSON(t, h, "/api/search?q="+fullSig, 200)
	if err := publishChildren(t.Context(), d, b, []db.Kernel{k}, []db.Output{{Commitment: raw[32:]}}); err != nil {
		t.Fatal(err)
	}
	liveJSON(t, h, "/api/search?q="+scalar, 409)
	if !strings.Contains(getRoute(t, h, "/search?q="+scalar, 200).Body.String(), "Multiple results") {
		t.Error("HTML selected an ambiguous identifier")
	}
}

func TestLiveAPIPaymentReference(t *testing.T) {
	d := openTestDB(t)
	if err := publishFixture(t.Context(), d, db.Block{Height: 17, Hash: strings.Repeat("ab", 32), PowAlgo: "RXM", Timestamp: 1700000000}); err != nil {
		t.Fatal(err)
	}
	ref := &tari.PaymentReferenceResponse{IsSpent: true, SpentHeight: 17, SpentBlockHash: bytes.Repeat([]byte{0xab}, 32),
		OutputHash: bytes.Repeat([]byte{0xb0}, 32), SpentTimestamp: 1700000000}
	lookup := paymentLookup{err: fmt.Errorf("private diagnostic"), ref: ref}
	h := liveServer(t, d, txsearch.New(d, lookup), nil).Handler()
	// An anonymous spend must not match an arbitrary query, even when we
	// have independently indexed the referenced spend block.
	rec := liveJSON(t, h, "/api/search?q="+scalar, 503)
	if strings.Contains(rec.Body.String(), "private diagnostic") || strings.Contains(rec.Body.String(), "/api/blocks/17") {
		t.Fatalf("spend without creation %s", rec.Body.String())
	}
	ref.BlockHash = bytes.Repeat([]byte{0xcd}, 32)
	// Tari PayRef for this creation block and output hash.
	ref.PaymentReferenceHex = "a48e2b430f863f3525be41f2ae0b43f807b3b0ca719688460a4dbac77eb2142c"
	ref.MinedTimestamp = 1700000000
	ref.Commitment = bytes.Repeat([]byte{0x42}, 32)
	ref.BlockHeight = 11
	ref.MinValuePromise = math.MaxUint64
	path := "/api/search?q=" + ref.PaymentReferenceHex
	rec = liveJSON(t, h, path, 200)
	hit := decodeJSON[apiSearchResult](t, rec)
	if hit.BlockConflict || hit.PaymentReference == nil || hit.PaymentReference.SpentBlockConflict {
		t.Fatal("outside coverage or matching hash reported as a conflict")
	}
	if hit.Kind != "payment_reference" || !hit.Partial || hit.BlockHeight == nil || *hit.BlockHeight != 11 || hit.BlockURL != "" || hit.PaymentReference == nil || hit.PaymentReference.SpentBlockURL != "/api/blocks/17" || hit.PaymentReference.MinValuePromise == nil || strings.Contains(rec.Body.String(), "private diagnostic") {
		t.Fatalf("valid creation with indexed spend %s", rec.Body.String())
	}
	if body := getRoute(t, h, "/search?q="+ref.PaymentReferenceHex, 200).Body.String(); !strings.Contains(body, "may be incomplete") || !strings.Contains(body, "href=\"/blocks/17\"") {
		t.Error("HTML suppressed partial lookup failure or confirmed spend")
	}
	ref.BlockHeight = 17
	ref.SpentBlockHash = ref.BlockHash
	lookup.err = nil
	h = liveServer(t, d, txsearch.New(d, lookup), nil).Handler()
	rec = liveJSON(t, h, path, 200)
	hit = decodeJSON[apiSearchResult](t, rec)
	if !hit.BlockConflict || !hit.PaymentReference.SpentBlockConflict || hit.Partial || hit.BlockURL != "" || hit.PaymentReference.SpentBlockURL != "" || *hit.PaymentReference.MinValuePromiseExact != math.MaxUint64 {
		t.Fatalf("wrong branch %s", rec.Body.String())
	}
	if body := getRoute(t, h, "/search?q="+ref.PaymentReferenceHex, 200).Body.String(); !strings.Contains(body, "node and the index disagree") || !strings.Contains(body, "spending block differs") || strings.Contains(body, "outside indexed coverage") || strings.Contains(body, "href=\"/blocks/17\"") {
		t.Error("conflicting branch labelled or linked as canonical")
	}
	ref.PaymentReferenceHex = strings.Repeat("ab", 32)
	liveJSON(t, h, path, 503)
	*ref = tari.PaymentReferenceResponse{IsSpent: true}
	liveJSON(t, h, path, 503)
}

type liveRPC struct {
	stateCalls *atomic.Int32
	tari.UnimplementedBaseNodeServer
	hits      int
	loc       tari.TransactionLocation
	fail      bool
	malformed bool
}

func (f liveRPC) TransactionState(_ context.Context, req *tari.TransactionStateRequest) (*tari.TransactionStateResponse, error) {
	if f.stateCalls != nil {
		f.stateCalls.Add(1)
	}
	if f.fail || fmt.Sprintf("%x%x", req.ExcessSig.PublicNonce, req.ExcessSig.Signature) != fullSig {
		return nil, status.Error(codes.Unavailable, "private diagnostic")
	}
	return &tari.TransactionStateResponse{Result: f.loc}, nil
}

func (f liveRPC) SearchKernels(req *tari.SearchKernelsRequest, stream tari.BaseNode_SearchKernelsServer) error {
	sig := req.Signatures[0]
	if f.malformed {
		sig = &tari.Signature{PublicNonce: bytes.Repeat([]byte{0x42}, 32), Signature: sig.Signature}
	}
	for range f.hits {
		if err := stream.Send(&tari.HistoricalBlock{Block: &tari.Block{Header: &tari.BlockHeader{Height: 3, Hash: bytes.Repeat([]byte{0xab}, 32), PrevHash: make([]byte, 32), Timestamp: 1700000000, Pow: &tari.ProofOfWork{}},
			Body: &tari.AggregateBody{Kernels: []*tari.TransactionKernel{{ExcessSig: sig}}},
		}}); err != nil {
			return err
		}
	}
	if f.fail {
		return status.Error(codes.Unavailable, "private diagnostic")
	}
	return nil
}

func TestLiveAPISearchStateLink(t *testing.T) {
	for _, q := range []string{fullSig, "0X" + strings.ToUpper(fullSig)} {
		var calls atomic.Int32
		h := liveServer(t, nil, nil, liveRPC{stateCalls: &calls, loc: tari.TransactionLocation_MEMPOOL}).Handler()
		html := getRoute(t, h, "/search?q="+q, 200).Body.String()
		if !strings.Contains(html, "does not check pending transactions") ||
			!strings.Contains(html, "may still be pending") ||
			!strings.Contains(html, `href="/tx-state?excess_sig=`+q+`"`) {
			t.Fatal("missing distinction between a mined-block miss and pending state")
		}
		hit := decodeJSON[apiSearchResult](t, liveJSON(t, h, "/api/search?q="+q, 200))
		if hit.Found || hit.TxStateURL != "/api/tx-state?excess_sig="+q || calls.Load() != 0 {
			t.Fatalf("unexpected search response %+v, state calls %d", hit, calls.Load())
		}
		state := decodeJSON[apiTxState](t, liveJSON(t, h, hit.TxStateURL, 200))
		if state.State != "MEMPOOL" || calls.Load() != 1 {
			t.Errorf("state=%s, calls=%d", state.State, calls.Load())
		}
	}
}

func TestLiveAPIKernelAndState(t *testing.T) {
	for _, tc := range []struct {
		node   liveRPC
		status int
	}{
		{liveRPC{}, 200}, {liveRPC{hits: 1}, 200}, {liveRPC{hits: 3}, 409}, {liveRPC{hits: 1, fail: true}, 503},
	} {
		h := liveServer(t, nil, nil, tc.node).Handler()
		rec := liveJSON(t, h, "/api/search?q="+fullSig, tc.status)
		if tc.status == 200 {
			hit := decodeJSON[apiSearchResult](t, rec)
			if hit.Found != (tc.node.hits == 1) || hit.TxStateURL != "/api/tx-state?excess_sig="+fullSig || hit.BlockURL != "" || hit.IndexedOnly || hit.Found && hit.Source != "live" {
				t.Errorf("kernel %s", rec.Body.String())
			}
		}
		if tc.node.fail {
			liveJSON(t, h, "/api/tx-state?excess_sig="+fullSig, 503)
		}
	}
	for _, loc := range []tari.TransactionLocation{tari.TransactionLocation_MEMPOOL, tari.TransactionLocation_MINED, tari.TransactionLocation_NOT_STORED, tari.TransactionLocation_UNKNOWN} {
		h := liveServer(t, nil, nil, liveRPC{loc: loc}).Handler()
		r := liveJSON(t, h, "/api/tx-state?excess_sig=0x"+fullSig, 200)
		v := decodeJSON[apiTxState](t, r)
		if v.State != loc.String() || v.ObservedAt.IsZero() || !strings.Contains(getRoute(t, h, "/tx-state?excess_sig="+fullSig, 200).Body.String(), ">"+v.State+"</strong>") {
			t.Errorf("state %s", r.Body.String())
		}
	}
}

func (f liveRPC) GetMempoolStats(context.Context, *tari.Empty) (*tari.MempoolStatsResponse, error) {
	if f.fail {
		return nil, status.Error(codes.Unavailable, "private diagnostic")
	}
	return &tari.MempoolStatsResponse{UnconfirmedWeight: math.MaxUint64, ReorgTxs: 1<<53 + 1}, nil
}

func (f liveRPC) GetMempoolTransactions(_ *tari.GetMempoolTransactionsRequest, stream tari.BaseNode_GetMempoolTransactionsServer) error {
	if f.fail {
		return status.Error(codes.Unavailable, "private diagnostic")
	}
	if f.malformed {
		return stream.Send(&tari.GetMempoolTransactionsResponse{Transaction: &tari.Transaction{}})
	}
	for i := range f.hits {
		kernels := []*tari.TransactionKernel{{Fee: math.MaxUint64, ExcessSig: &tari.Signature{Signature: []byte{1}}}, {Fee: uint64(i)}}
		row := &tari.GetMempoolTransactionsResponse{Transaction: &tari.Transaction{Body: &tari.AggregateBody{Kernels: kernels}}}
		if err := stream.Send(row); err != nil {
			return err
		}
	}
	return nil
}

func TestLiveAPIRejectsMalformedEvidence(t *testing.T) {
	h := liveServer(t, nil, nil, liveRPC{hits: 1, malformed: true, loc: tari.TransactionLocation(77)}).Handler()
	liveJSON(t, h, "/api/search?q="+fullSig, 503)
	liveJSON(t, h, "/api/tx-state?excess_sig="+fullSig, 503)
	pool := decodeJSON[apiMempool](t, liveJSON(t, h, "/api/mempool", 200))
	if !pool.Partial || pool.Stats == nil || pool.TxError == "" || pool.TxObserved != nil || len(pool.Transactions) != 0 {
		t.Fatalf("missing body reported as observed transaction: %+v", pool)
	}
}

func TestLiveAPIMempool(t *testing.T) {
	for _, denyList := range []bool{false, true} {
		rec := liveJSON(t, liveServer(t, nil, nil, mempoolNode{denyList: denyList}).Handler(), "/api/mempool", 200)
		out := decodeJSON[apiMempool](t, rec)
		if !out.Partial || out.Transactions == nil {
			t.Fatalf("missing partial status or array %s", rec.Body.String())
		}
		if denyList {
			if out.TxError == "" || out.TxObserved != nil || out.StatsObserved == nil || out.Stats.UnconfirmedWeight != 1234567 {
				t.Fatal(rec.Body.String())
			}
		} else if out.StatsError == "" || out.StatsObserved != nil || out.TxObserved == nil || len(out.Transactions) != 1 || *out.Transactions[0].FeeExact != 1_000_042 || len(out.Transactions[0].ExcessSig) != 128 {
			t.Fatal(rec.Body.String())
		}
	}
	liveJSON(t, liveServer(t, nil, nil, liveRPC{fail: true}).Handler(), "/api/mempool", 503)
	for _, count := range []int{0, 2, 1001} {
		rec := liveJSON(t, liveServer(t, nil, nil, liveRPC{hits: count}).Handler(), "/api/mempool", 200)
		out := decodeJSON[apiMempool](t, rec)
		if out.Transactions == nil || out.Partial != (count > 1000) || out.Stats.UnconfirmedWeightExact != math.MaxUint64 || out.Stats.ReorgTxsExact != 1<<53+1 {
			t.Fatal(rec.Body.String())
		}
		if count == 2 {
			if len(out.Transactions) != 2 || out.Transactions[0].ExcessSig != "" || *out.Transactions[0].FeeExact != math.MaxUint64 || out.Transactions[1].FeeExact != nil || out.Transactions[1].Fee != nil {
				t.Fatal(rec.Body.String())
			}
		} else if len(out.Transactions) != 0 {
			t.Error("published a partial transaction list")
		}
	}
}

func TestLiveAPIHistory(t *testing.T) {
	d := openTestDB(t)
	if _, err := d.Pool.Exec(t.Context(), `TRUNCATE mempool_snapshots`); err != nil {
		t.Fatal(err)
	}
	h := liveServer(t, d, txsearch.New(d, nil), nil).Handler()
	const path = "/api/mempool/history?from=2026-01-02T02:00:00.000002%2B02:00&to=2026-01-02T00:00:00.000003Z"
	empty := decodeJSON[apiMempoolHistory](t, liveJSON(t, h, path, 200))
	if empty.Snapshots == nil || len(empty.Snapshots) > 0 || empty.From.Format(time.RFC3339Nano) != "2026-01-02T00:00:00.000002Z" {
		t.Fatal(empty)
	}
	for i, offset := range []int{1, 0, 1, 2, -1} {
		row := db.MempoolSnapshot{SnapshotTime: empty.From.Add(time.Duration(offset) * time.Microsecond), UnconfirmedTxs: int32(i), UnconfirmedWeight: 1<<53 + 1}
		if err := d.InsertMempoolSnapshot(t.Context(), row); err != nil {
			t.Fatal(err)
		}
	}
	rec := liveJSON(t, h, path, 200)
	rows := decodeJSON[apiMempoolHistory](t, rec).Snapshots
	if len(rows) != 3 || rows[0].UnconfirmedTxs != 1 || rows[1].UnconfirmedTxs != 0 || rows[2].UnconfirmedTxs != 2 || rows[0].UnconfirmedWeightExact != 1<<53+1 {
		t.Fatal(rec.Body.String())
	}
	if _, err := d.Pool.Exec(t.Context(), `INSERT INTO mempool_snapshots(snapshot_time,unconfirmed_txs,reorg_txs,unconfirmed_weight) SELECT $1,0,0,0 FROM generate_series(1,1000)`, empty.From); err != nil {
		t.Fatal(err)
	}
	liveJSON(t, h, path, 400)
	d.Close()
	liveJSON(t, h, path, 503)
}

func TestLiveAPIServedSchema(t *testing.T) {
	// Check the JSON supplied to Swagger UI, including shared error references.
	type response struct {
		Ref     string `json:"$ref"`
		Content map[string]struct {
			Schema struct {
				Ref string `json:"$ref"`
			}
		}
	}
	type schema struct {
		Properties map[string]struct {
			Type string
			Ref  string `json:"$ref"`
		}
	}
	type document struct {
		Paths map[string]struct {
			Get struct{ Responses map[string]response }
		}
		Components struct {
			Responses map[string]response
			Schemas   map[string]schema
		}
	}
	h := liveServer(t, nil, nil, nil).Handler()
	doc := decodeJSON[document](t, getRoute(t, h, "/api/spec?format=json", 200))
	for _, tc := range []struct {
		path, success string
		statuses      []string
	}{
		{"/api/search", "TransactionSearch", []string{"200", "400", "409", "429", "503"}},
		{"/api/tx-state", "TransactionState", []string{"200", "400", "429", "503"}},
		{"/api/mempool", "LiveMempool", []string{"200", "429", "503"}},
		{"/api/mempool/history", "MempoolHistory", []string{"200", "400", "429", "503"}},
	} {
		for _, code := range tc.statuses {
			want := "ApiError"
			if code == "200" {
				want = tc.success
			}
			entry := doc.Paths[tc.path].Get.Responses[code]
			if entry.Ref != "" {
				entry = doc.Components.Responses[strings.TrimPrefix(entry.Ref, "#/components/responses/")]
			}
			if ref := entry.Content["application/json"].Schema.Ref; ref != "#/components/schemas/"+want || len(doc.Components.Schemas[want].Properties) == 0 {
				t.Errorf("%s %s uses %q, expected %s", tc.path, code, ref, want)
			}
		}
	}
	for name, fields := range map[string][]string{
		"TransactionSearch":  {"block_height_exact", "observed_at", "index_status", "tx_state_url"},
		"PaymentReference":   {"spent_height_exact", "min_value_promise_exact"},
		"MempoolSnapshot":    {"unconfirmed_weight_exact", "snapshot_time"},
		"MempoolStats":       {"unconfirmed_weight_exact", "unconfirmed_txs_exact", "reorg_txs_exact"},
		"PendingTransaction": {"fee_micro_minotari_exact"},
	} {
		for _, field := range fields {
			if doc.Components.Schemas[name].Properties[field].Type != "string" {
				t.Errorf("%s.%s must be a string", name, field)
			}
		}
	}
}

func TestLiveIndexedEvidenceMustAgree(t *testing.T) {
	d := openTestDB(t)
	b := db.Block{Height: 3, Hash: strings.Repeat("ab", 32), PowAlgo: "RXM", Timestamp: 1700000000}
	// The block hash agrees. The indexed kernel lacks the signature the peer reported.
	if err := publishChildren(t.Context(), d, b, []db.Kernel{{}}, nil); err != nil {
		t.Fatal(err)
	}
	h := liveServer(t, d, nil, liveRPC{hits: 1}).Handler()
	rec := liveJSON(t, h, "/api/search?q="+fullSig, 503)
	if rec.Header().Get("X-Index-Status") != "unavailable" || strings.Contains(rec.Body.String(), "/api/blocks/3") {
		t.Error("linked contradictory kernel")
	}
}

func TestPaymentReferenceRequiresIndexedCommitment(t *testing.T) {
	d := openTestDB(t)
	ref := &tari.PaymentReferenceResponse{
		PaymentReferenceHex: "a48e2b430f863f3525be41f2ae0b43f807b3b0ca719688460a4dbac77eb2142c",
		BlockHeight:         17, BlockHash: bytes.Repeat([]byte{0xcd}, 32), MinedTimestamp: 1700000000,
		Commitment: bytes.Repeat([]byte{0x42}, 32), OutputHash: bytes.Repeat([]byte{0xb0}, 32),
	}
	b := db.Block{Height: 17, Hash: strings.Repeat("cd", 32), PowAlgo: "RXM", Timestamp: 1700000000}
	if err := publishChildren(t.Context(), d, b, nil, []db.Output{{Commitment: ref.Commitment}}); err != nil {
		t.Fatal(err)
	}
	h := liveServer(t, d, txsearch.New(d, paymentLookup{ref: ref}), nil).Handler()
	path := "/api/search?q=" + ref.PaymentReferenceHex
	hit := decodeJSON[apiSearchResult](t, liveJSON(t, h, path, 200))
	if hit.BlockURL != "/api/blocks/17" || hit.BlockConflict {
		t.Error("no link for matching reference")
	}
	ref.MinedTimestamp++
	liveJSON(t, h, path, 503)
	ref.MinedTimestamp--
	ref.Commitment[0]++
	liveJSON(t, h, path, 503)
}
