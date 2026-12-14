package reconcile

import (
	"bytes"
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// Build internally consistent synthetic bodies for the PostgreSQL tests.
// Their synthetic genesis is pinned only by the test, never by Compare.
// Independently calculated encoding and root vectors are checked separately.
func sealTestBody(t *testing.T, net uint32, block *tg.Block, kernels *txhash.Peaks) {
	t.Helper()
	h, body := block.Header, block.Body
	d := txhash.New(net)
	var inputs, outputs, normal txhash.Peaks
	zero := make([]byte, 32)
	sig := &tg.ComAndPubSignature{EphemeralCommitment: zero, EphemeralPubkey: zero, UA: zero, UX: zero, UY: zero}
	for i := range body.Inputs {
		in := &tg.TransactionInput{Features: &tg.OutputFeatures{}, Commitment: zero, SenderOffsetPublicKey: zero, MetadataSignature: sig, ScriptSignature: sig, RangeproofHash: zero, Covenant: []byte{0}, InputData: []byte{byte(i), byte(i >> 8)}}
		hash, err := d.Input(in)
		if err != nil {
			t.Fatal(err)
		}
		in.Hash = hash[:]
		body.Inputs[i] = in
		inputs.Push(bodyTree, hash)
	}
	for _, o := range body.Outputs {
		o.MetadataSignature, o.SenderOffsetPublicKey, o.Covenant = sig, zero, []byte{0}
		hash, err := d.Output(o)
		if err != nil {
			t.Fatal(err)
		}
		o.Hash = hash[:]
		if o.Features.OutputType == 1 {
			outputs.Push(bodyTree, hash)
		} else {
			normal.Push(bodyTree, hash)
		}
	}
	outputs.Push(bodyTree, normal.Root(bodyTree))
	inputRoot, outputRoot := inputs.Root(bodyTree), outputs.Root(bodyTree)
	h.InputMr, h.BlockOutputMr = inputRoot[:], outputRoot[:]
	for _, k := range body.Kernels {
		hash, err := d.Kernel(k)
		if err != nil {
			t.Fatal(err)
		}
		k.Hash = hash[:]
		if kernels != nil {
			kernels.Push(kernelTree, hash)
		}
	}
	if kernels != nil {
		root := kernels.Root(kernelTree)
		h.KernelMr = root[:]
		h.KernelMmrSize = kernels.Leaves()
	}
}

func TestCannotOverridePublicGenesis(t *testing.T) {
	for _, network := range []uint32{0, 38} {
		err := Compare(context.Background(), nil, Options{Network: network, Genesis: strings.Repeat("0", 64)}, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "trusted genesis conflicts") {
			t.Fatal("accepted a foreign public genesis")
		}
	}
}

func TestBodyPreimageMutations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*tg.Block)
	}{
		{"input data", func(b *tg.Block) { b.Body.Inputs[0].InputData[0]++ }},
		{"spent output", func(b *tg.Block) { b.Body.Inputs[0].Features.Maturity++ }},
		{"fee", func(b *tg.Block) { b.Body.Kernels[0].Fee++ }},
		{"kernel root", func(b *tg.Block) { b.Header.KernelMr[0]++ }},
		{"input root", func(b *tg.Block) { b.Header.InputMr[0]++ }},
		{"output root", func(b *tg.Block) { b.Header.BlockOutputMr[0]++ }},
		{"coinbase claim", func(b *tg.Block) { b.Body.Outputs[0].Features.CoinbaseExtra[0]++ }},
		{"payment reference", func(b *tg.Block) { b.Body.Outputs[0].PaymentReference = []byte{7} }},
		{"unknown feature", func(b *tg.Block) { b.Body.Outputs[0].Features.OutputType = 99 }},
		{"unsupported output version", func(b *tg.Block) { b.Body.Outputs[0].Version = 9 }},
		{"signature", func(b *tg.Block) { b.Body.Outputs[0].MetadataSignature = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := fixture(t, "").rows[1].Block
			b.Body.Inputs = make([]*tg.TransactionInput, 1)
			sealTestBody(t, 0, b, new(txhash.Peaks))
			d := txhash.New(0)
			var counts bodyProofs
			if err := counts.verify(d, b, new(txhash.Peaks)); err != nil {
				t.Fatal(err)
			}
			tc.change(b)
			if err := counts.verify(d, b, new(txhash.Peaks)); err == nil || counts.BodyRoots != 1 || counts.KernelRoots != 1 {
				t.Fatal("accepted mutation or published partial counts")
			}
		})
	}
}

func TestMMRPeaks(t *testing.T) {
	roots := map[int]string{
		0:  "c14803066909d6d22abf0d2d2782e8936afc3f713f2af3a4ef5c42e8400c1303",
		1:  "867dcdf227269d4d59bbe228f890d4e7b6712c0cc0670834820ec686b09c06d8",
		2:  "b02a5632625f6805145680d183c7c46f591e61097de85c3cb262bf5acc9b5ddc",
		7:  "d0c2a12da6aa8cdf13530f44549176b17a049adae5df9bfd7ee6c43780825700",
		19: "ce7b5ae7db91ae64867bb30fa32442e3d4e2d72a083e1e54b9db91257c665c40",
		32: "b18652898d791b48366ebe9000066d95bfdff88bad3ab9e1501a7d56f8cbf354",
	}
	var p txhash.Peaks
	for i := 0; i <= 32; i++ {
		root := p.Root(kernelTree)
		if want, ok := roots[i]; ok && hex.EncodeToString(root[:]) != want {
			t.Fatalf("root %d: %x", i, root)
		}
		p.Push(kernelTree, [32]byte(bytes.Repeat([]byte{byte(i)}, 32)))
	}
}

// Fixed BLAKE2b vectors encoded independently in Python. Exercise the
// optional burn fields, a multi-byte script length and the spent-output
// reconstruction from a proof digest instead of the original proof.
func TestBurnBodyVectors(t *testing.T) {
	rep := func(value byte) []byte { return bytes.Repeat([]byte{value}, 32) }
	sig := func(n byte) *tg.ComAndPubSignature {
		return &tg.ComAndPubSignature{EphemeralCommitment: rep(n), EphemeralPubkey: rep(n + 1), UA: rep(n + 2), UX: rep(n + 3), UY: rep(n + 4)}
	}
	check := func(what, want string, got [32]byte, err error) {
		t.Helper()
		if err != nil || hex.EncodeToString(got[:]) != want {
			t.Fatalf("%s: %x, %v", what, got, err)
		}
	}
	d := txhash.New(38)
	k := &tg.TransactionKernel{Features: 2, Fee: 9876543210, LockHeight: 555, Excess: rep(1), ExcessSig: &tg.Signature{PublicNonce: rep(2), Signature: rep(3)}, BurnCommitment: rep(4)}
	kh, err := d.Kernel(k)
	check("kernel", "74103abe495945e593293ca58b7e441af1c710431830bc4760b055a0c1d2d58c", kh, err)
	f := &tg.OutputFeatures{OutputType: 2, Maturity: 125, SidechainFeature: &tg.SideChainFeature{
		Feature: &tg.SideChainFeature_ConfidentialOutput{ConfidentialOutput: &tg.ConfidentialOutputData{ClaimPublicKey: rep(9)}},
	}}
	o := &tg.TransactionOutput{
		Features: f, Commitment: rep(1), Script: bytes.Repeat([]byte{8}, 200), SenderOffsetPublicKey: rep(2), MetadataSignature: sig(3),
		Covenant: []byte{0}, EncryptedData: rep(12), MinimumValuePromise: 9876543210, RangeProof: &tg.RangeProof{ProofBytes: rep(11)},
	}
	oh, err := d.Output(o)
	check("output", "ab8aa4810d2a9171757b31368cf225a4e57c29d698330db04328def0e9af41d9", oh, err)
	check("payment reference", "471574655b328e96a7f53f97c8b2b8534436d1fdb64ccd2c48ae93d9aaf99702", hashPair(payRefTag, [32]byte(rep(7)), oh), nil)
	proof, err := hex.DecodeString("caaf3032e4d839525bc9125e943af6c8671aa5d7085260a6f6c5d01bd0ae8a9a")
	if err != nil {
		t.Fatal(err)
	}
	in := &tg.TransactionInput{Features: f, Commitment: o.Commitment, Script: o.Script, SenderOffsetPublicKey: o.SenderOffsetPublicKey,
		MetadataSignature: o.MetadataSignature, Covenant: o.Covenant, EncryptedData: o.EncryptedData, MinimumValuePromise: o.MinimumValuePromise,
		ScriptSignature: sig(13), InputData: rep(18), RangeproofHash: proof}
	ih, err := d.Input(in)
	check("input", "e99512fd924f13999d3363b0be64d902b16415d61504d64d6042421d4deb465c", ih, err)
}
