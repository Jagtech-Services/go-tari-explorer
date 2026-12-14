package txsearch

import (
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"testing"

	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/protobuf/proto"
)

func testLiveHeader(height uint64, hash []byte) *tari.BlockHeader {
	return &tari.BlockHeader{Height: height, Hash: hash, PrevHash: hexBytes(32, 0), Timestamp: 1700000000, Pow: &tari.ProofOfWork{}}
}

func TestLiveBlockMembership(t *testing.T) {
	raw := append(hexBytes(32, 1), hexBytes(32, 2)...)
	nonce, scalar := raw[:32], raw[32:]
	match := &tari.TransactionKernel{ExcessSig: &tari.Signature{PublicNonce: nonce, Signature: scalar}}
	otherNonce := &tari.TransactionKernel{ExcessSig: &tari.Signature{PublicNonce: scalar, Signature: scalar}}
	otherScalar := &tari.TransactionKernel{ExcessSig: &tari.Signature{PublicNonce: nonce, Signature: nonce}}
	for _, tc := range []struct {
		name      string
		kind      Kind
		body      *tari.AggregateBody
		ambiguous bool
	}{
		{"missing body", KindKernel, nil, false},
		{"missing signature", KindKernel, &tari.AggregateBody{Kernels: []*tari.TransactionKernel{{}}}, false},
		{"halves in separate kernels", KindKernel, &tari.AggregateBody{Kernels: []*tari.TransactionKernel{otherNonce, otherScalar}}, false},
		{"duplicate signature", KindKernel, &tari.AggregateBody{Kernels: []*tari.TransactionKernel{match, match}}, true},
		{"unrelated commitment", KindOutput, &tari.AggregateBody{Outputs: []*tari.TransactionOutput{{Commitment: nonce}}}, false},
		{"duplicate commitment", KindOutput, &tari.AggregateBody{Outputs: []*tari.TransactionOutput{{Commitment: scalar}, {Commitment: scalar}}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeBaseNodeServer()
			row := &tari.HistoricalBlock{Block: &tari.Block{Header: testLiveHeader(3, hexBytes(32, 3)), Body: tc.body}}
			key := hex.EncodeToString(raw)
			if tc.kind == KindKernel {
				fake.kernelBlocks[key] = row
			} else {
				key = hex.EncodeToString(scalar)
				fake.utxoBlocks[key] = row
			}
			client, cleanup := startFakeServer(t, fake)
			defer cleanup()
			got, err := New(nil, client).Search(t.Context(), "0X"+strings.ToUpper(key))
			if err == nil || got.Found || errors.Is(err, ErrAmbiguous) != tc.ambiguous {
				t.Fatalf("result %+v, err %v", got, err)
			}
		})
	}
	for _, change := range []func(*tari.BlockHeader){
		func(h *tari.BlockHeader) { h.Hash = []byte{1} },
		func(h *tari.BlockHeader) { h.PrevHash = nil },
		func(h *tari.BlockHeader) { h.Height = math.MaxInt64 },
		func(h *tari.BlockHeader) { h.Timestamp = 0 },
		func(h *tari.BlockHeader) { h.Timestamp = math.MaxUint64 },
		func(h *tari.BlockHeader) { h.Pow = nil },
		func(h *tari.BlockHeader) { h.Pow.PowAlgo = 4 },
	} {
		h := testLiveHeader(3, hexBytes(32, 3))
		change(h)
		b := &tari.HistoricalBlock{Block: &tari.Block{Header: h, Body: &tari.AggregateBody{Kernels: []*tari.TransactionKernel{match}}}}
		if got, err := liveResult(hex.EncodeToString(raw), raw, KindKernel, []*tari.HistoricalBlock{b}); err == nil || got.Found {
			t.Errorf("accepted invalid live header %v", h)
		}
	}
}

func TestPaymentReferenceEvidence(t *testing.T) {
	// Real v6.3.0 LocalNet GetBlocks and SearchPaymentReferences vector.
	const key = "6f40fe36c9dfc693268c208007402714d4c84e37c84348c861eccf418fdacd96"
	raw := func(text string) []byte {
		b, err := hex.DecodeString(text)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	creation := &tari.PaymentReferenceResponse{
		PaymentReferenceHex: key, BlockHeight: 1, MinedTimestamp: 1797208725, MinValuePromise: 18462816327,
		BlockHash:  raw("faf81bbf8e74bf2d8fd993d473c4f53afac342d008236b887e93c40725921d27"),
		OutputHash: raw("3230fc236a8afa0e8de6715c8d073860b446ff942453c4b1efb911c401924db7"),
		Commitment: raw("c8b041415fa9285cc71da2e638186d240bda7629d5277e772b386a6ab2c84321"),
	}
	check := func(r *tari.PaymentReferenceResponse, ok bool) {
		t.Helper()
		got, err := New(nil, mixedLookup{ref: r}).Search(t.Context(), "0x"+strings.ToUpper(key))
		if got.Found != ok || (err == nil) != ok {
			t.Fatalf("expected valid=%v, got %+v err=%v", ok, got, err)
		}
	}
	check(creation, true)
	invalidHeight := proto.Clone(creation).(*tari.PaymentReferenceResponse)
	invalidHeight.BlockHeight = math.MaxUint64
	check(invalidHeight, false)
	spent := proto.Clone(creation).(*tari.PaymentReferenceResponse)
	spent.IsSpent = true
	spent.SpentBlockHash = hexBytes(32, 7)
	spent.SpentHeight = 3
	spent.SpentTimestamp = creation.MinedTimestamp - 1 // Times can regress between blocks.
	check(spent, true)
	same := proto.Clone(spent).(*tari.PaymentReferenceResponse)
	same.SpentHeight, same.SpentBlockHash = same.BlockHeight, same.BlockHash
	check(same, false)
	same.SpentTimestamp = same.MinedTimestamp
	check(same, true)
	for _, change := range []func(*tari.PaymentReferenceResponse){
		func(r *tari.PaymentReferenceResponse) { r.PaymentReferenceHex = "" },
		func(r *tari.PaymentReferenceResponse) { r.PaymentReferenceHex = strings.Repeat("01", 32) },
		func(r *tari.PaymentReferenceResponse) { r.OutputHash[1]++ },
		func(r *tari.PaymentReferenceResponse) { r.BlockHash[1]++ },
		func(r *tari.PaymentReferenceResponse) { r.Commitment = nil },
		func(r *tari.PaymentReferenceResponse) { r.MinedTimestamp = 0 },
		func(r *tari.PaymentReferenceResponse) { r.MinedTimestamp = math.MaxUint64 },
		func(r *tari.PaymentReferenceResponse) { r.SpentTimestamp = math.MaxUint64 },
		func(r *tari.PaymentReferenceResponse) { r.SpentHeight = math.MaxInt64 },
		func(r *tari.PaymentReferenceResponse) { r.IsSpent = false },
		func(r *tari.PaymentReferenceResponse) { r.SpentHeight = 0 },
		func(r *tari.PaymentReferenceResponse) { r.SpentHeight = 1 },
		func(r *tari.PaymentReferenceResponse) { r.SpentBlockHash = r.BlockHash },
		func(r *tari.PaymentReferenceResponse) { r.SpentBlockHash = []byte{1} },
		func(r *tari.PaymentReferenceResponse) { r.SpentTimestamp = 0 },
	} {
		r := proto.Clone(spent).(*tari.PaymentReferenceResponse)
		change(r)
		check(r, false)
	}
	check(&tari.PaymentReferenceResponse{IsSpent: true}, false)
	check(&tari.PaymentReferenceResponse{BlockHash: []byte{1}}, false)
	onlySpend := &tari.PaymentReferenceResponse{IsSpent: true, SpentHeight: 3, SpentTimestamp: spent.SpentTimestamp, SpentBlockHash: spent.SpentBlockHash, OutputHash: spent.OutputHash}
	check(onlySpend, false)
	onlySpend.PaymentReferenceHex = key
	check(onlySpend, false)
	onlySpend.BlockHeight = 1
	check(onlySpend, false)
}

func TestUnsupportedTransactionLocation(t *testing.T) {
	fake := newFakeBaseNodeServer()
	key := hex.EncodeToString(hexBytes(64, 42))
	fake.txStates[key] = tari.TransactionLocation(77)
	client, cleanup := startFakeServer(t, fake)
	defer cleanup()
	if got, err := New(nil, client).CheckTransactionState(t.Context(), key); err == nil || got.State != "" {
		t.Fatalf("unsupported enum became a node observation: %+v, %v", got, err)
	}
}
