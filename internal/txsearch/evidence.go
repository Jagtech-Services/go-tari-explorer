package txsearch

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strings"

	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"golang.org/x/crypto/blake2b"
)

// liveHeader checks the parts of a historical reply required to identify
// and link the creating block. This does not prove that the block is canonical.
func liveHeader(h *tari.BlockHeader) bool {
	return h != nil && len(h.Hash) == 32 && len(h.PrevHash) == 32 &&
		h.Height < math.MaxInt64 && h.Timestamp > 0 && h.Timestamp <= math.MaxInt64 &&
		h.Pow != nil && h.Pow.PowAlgo <= 3
}

// SearchKernels and SearchUtxos return a historical block. Confirm the
// identifier occurs exactly once in its body before exposing the header.
func matchingChildren(body *tari.AggregateBody, raw []byte, kind Kind) int {
	matches := 0
	switch {
	case kind == KindKernel && len(raw) == 64:
		for _, k := range body.GetKernels() {
			sig := k.GetExcessSig()
			if bytes.Equal(sig.GetPublicNonce(), raw[:32]) && bytes.Equal(sig.GetSignature(), raw[32:]) {
				matches++
			}
		}
	case kind == KindOutput && len(raw) == 32:
		for _, output := range body.GetOutputs() {
			if bytes.Equal(output.GetCommitment(), raw) {
				matches++
			}
		}
	}
	return matches
}

// Tari v6.3.0 common_types/src/payment_reference.rs and hashing/src/domains.rs.
// The domain tag and each hasher update have little-endian u64 length prefixes.
func paymentReference(blockHash, outputHash []byte) string {
	const domain = "com.tari.base_layer.wallet.payment_reference.v1.payment_reference"
	buf := make([]byte, 0, 3*8+len(domain)+2*32)
	for _, part := range [][]byte{[]byte(domain), blockHash, outputHash} {
		buf = binary.LittleEndian.AppendUint64(buf, uint64(len(part)))
		buf = append(buf, part...)
	}
	hash := blake2b.Sum256(buf)
	return hex.EncodeToString(hash[:])
}

// The payref lookup must identify the creating block and output. The
// output-hash lookup in Tari can return a spend alone, but a spend cannot
// establish which payment reference was requested.
func validReference(key string, r *tari.PaymentReferenceResponse) bool {
	if r == nil || len(r.OutputHash) != 32 || len(r.BlockHash) != 32 ||
		len(r.Commitment) != 32 || r.BlockHeight >= math.MaxInt64 ||
		r.MinedTimestamp == 0 || r.MinedTimestamp > math.MaxInt64 ||
		!strings.EqualFold(r.PaymentReferenceHex, key) || paymentReference(r.BlockHash, r.OutputHash) != key {
		return false
	}
	if !r.IsSpent {
		return r.SpentHeight == 0 && len(r.SpentBlockHash) == 0 && r.SpentTimestamp == 0
	}
	if len(r.SpentBlockHash) != 32 || r.SpentHeight >= math.MaxInt64 ||
		r.SpentTimestamp == 0 || r.SpentTimestamp > math.MaxInt64 {
		return false
	}
	// Block times need not be monotonic. Compare heights and hashes.
	if r.SpentHeight < r.BlockHeight {
		return false
	}
	sameBlock := bytes.Equal(r.SpentBlockHash, r.BlockHash)
	return sameBlock == (r.SpentHeight == r.BlockHeight) && (!sameBlock || r.SpentTimestamp == r.MinedTimestamp)
}
