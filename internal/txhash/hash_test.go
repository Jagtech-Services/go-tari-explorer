package txhash

import (
	"encoding/hex"
	"testing"

	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func TestOutputIdentityAndPayment(t *testing.T) {
	zero := make([]byte, 32)
	sig := &tg.ComAndPubSignature{EphemeralCommitment: zero, EphemeralPubkey: zero, UA: zero, UX: zero, UY: zero}
	o := &tg.TransactionOutput{Features: &tg.OutputFeatures{Maturity: 3}, Commitment: zero, SenderOffsetPublicKey: zero, MetadataSignature: sig, Covenant: []byte{0}}
	in := &tg.TransactionInput{Features: o.Features, Commitment: o.Commitment, SenderOffsetPublicKey: zero, MetadataSignature: sig, Covenant: o.Covenant, RangeproofHash: zero}
	for _, net := range []uint32{0, 38, 16} {
		d := New(net)
		original, err := d.Output(o)
		if err != nil {
			t.Fatal(err)
		}
		spent, err := d.SpentOutput(in)
		if err != nil || spent != original {
			t.Fatal("output and referenced output disagree", net, err)
		}
		in.RangeproofHash = make([]byte, 32)
		in.RangeproofHash[0] = 1
		changed, err := d.SpentOutput(in)
		if err != nil || changed == original {
			t.Fatal("proof hash ignored")
		}
		in.RangeproofHash = zero
	}
	if _, err := New(0).SpentOutput(&tg.TransactionInput{OutputHash: zero}); err == nil {
		t.Fatal("compact input treated as full spend evidence")
	}
	// Independently computed with little-endian length prefixes on the
	// domain, creating block and output. These identifiers are synthetic.
	var block, hash [32]byte
	for i := range block {
		block[i] = 0xcd
		hash[i] = 0xef
	}
	ref := PaymentReference(block, hash)
	if hex.EncodeToString(ref[:]) != "67313df2b01415d06b9d78b318b07f72584829368625d1da34eea1edece1a11b" {
		t.Fatalf("payment reference %x", ref)
	}
	if PaymentReference(hash, block) == ref {
		t.Fatal("arguments interchangeable")
	}
}
