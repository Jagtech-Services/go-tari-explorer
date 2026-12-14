package server

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
)

// These tests use no live fallback. A peer may legitimately return a clean
// miss for a creation and spend that took place below its pruning floor.
func TestSearchIndexedPayments(t *testing.T) {
	for _, state := range []string{"spent", "same genesis", "unknown", "burned", "legacy suffix", "ambiguous"} {
		t.Run(state, func(t *testing.T) {
			d := openTestDB(t)
			block := bytes.Repeat([]byte{0x11}, 32)
			output := bytes.Repeat([]byte{0x22}, 32)
			ref := txhash.PaymentReference([32]byte(block), [32]byte(output))
			q := hex.EncodeToString(ref[:])
			gen := hex.EncodeToString(block)
			a := db.IndexedBlock{
				Block:    db.Block{Hash: gen, PrevHash: strings.Repeat("0", 64), Timestamp: 1001, PowAlgo: "RXM", OutputCount: 1},
				Outputs:  []db.Output{{Commitment: bytes.Repeat([]byte{0x33}, 32)}},
				Payments: &db.PaymentIndex{Created: []db.Receipt{{Reference: ref[:], OutputHash: output, Minimum: math.MaxUint64}}},
			}
			b := db.IndexedBlock{
				Block:    db.Block{Height: 1, Hash: strings.Repeat("ab", 32), PrevHash: gen, Timestamp: 1000, PowAlgo: "RXM"},
				Payments: &db.PaymentIndex{},
			}
			switch state {
			case "spent":
				b.Payments.Spent = [][]byte{output}
			case "same genesis":
				a.Payments.Spent = [][]byte{output}
			case "burned":
				a.Outputs[0].OutputType = 2
			case "ambiguous":
				a.Outputs[0].Commitment = ref[:]
			case "legacy suffix":
				b.Payments = nil
			}
			if e := d.Publish(t.Context(), db.ChainState{}, []db.IndexedBlock{a, b}, nil, gen, "12"); e != nil {
				t.Fatal(e)
			}
			h := liveServer(t, d, txsearch.New(d, nil), nil).Handler()
			if state == "ambiguous" {
				liveJSON(t, h, "/api/search?q="+q, 409)
				return
			}
			v := decodeJSON[apiSearchResult](t, liveJSON(t, h, "/api/search?q=0X"+strings.ToUpper(q), 200))
			body := getRoute(t, h, "/search?q="+q, 200).Body.String()
			p := v.PaymentReference
			if !v.Found || v.Source != "indexed" || !v.IndexedOnly || v.Partial || v.BlockURL != "/api/blocks/0" || v.Kind != "payment_reference" || v.BlockHash != gen || p == nil ||
				p.MinValuePromiseExact == nil || *p.MinValuePromiseExact != math.MaxUint64 || p.OutputHash != hex.EncodeToString(output) ||
				!strings.Contains(body, "Match found") || !strings.Contains(body, "/blocks/0") {
				t.Fatalf("indexed payment fields: %+v %+v", v, p)
			}
			if state == "legacy suffix" {
				if v.PaymentStart != nil || !strings.Contains(body, "coverage is incomplete") {
					t.Fatal("uncovered suffix reported complete")
				}
			} else if v.PaymentStart == nil || *v.PaymentStart != 0 {
				t.Fatal("missing genesis coverage")
			}
			// HTML includes the same receipt evidence as the API, including
			// identifiers and the exact amount bound supplied by the node.
			for _, value := range []string{"Payment reference", "Output hash", "Commitment", "Minimum value promise", p.OutputHash, p.Commitment, "18446744073709551615", "1970-01-01 00:16:41 UTC"} {
				if !strings.Contains(body, value) {
					t.Errorf("HTML missing %q", value)
				}
			}
			switch state {
			case "spent", "same genesis":
				h := uint64(1)
				if state == "same genesis" {
					h = 0
				}
				if p.SpendStatus != "spent" || p.IsSpent == nil || !*p.IsSpent || p.SpentHeightExact == nil || *p.SpentHeightExact != h || p.SpentBlockURL != fmt.Sprintf("/api/blocks/%d", h) || !strings.Contains(body, "Spent at height") {
					t.Fatalf("spend mismatch: %+v", p)
				}
				if !strings.Contains(body, p.SpentBlockHash) || !strings.Contains(body, "Spending block hash") || (state == "spent" && !strings.Contains(body, "1970-01-01 00:16:40 UTC")) {
					t.Fatal("missing spending block evidence")
				}
			case "burned":
				if p.SpendStatus != "burned" || p.IsSpent != nil || !strings.Contains(body, "Burned") {
					t.Fatalf("burned output: %+v", p)
				}
			default:
				if p.SpendStatus != "not_observed" || p.IsSpent != nil || !strings.Contains(body, "No spend observed") {
					t.Fatalf("false unspent claim: %+v", p)
				}
			}
		})
	}
}
