package indexer

import (
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	tg "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func TestPaymentEvidence(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*tg.Block)
	}{
		{"wrong output hash", func(b *tg.Block) { b.Body.Outputs[0].Hash[0]++ }},
		{"wrong reference", func(b *tg.Block) { b.Body.Outputs[0].PaymentReference = make([]byte, 32) }},
		{"missing hash", func(b *tg.Block) { b.Body.Outputs[0].Hash = nil }},
		{"changed input data", func(b *tg.Block) { b.Body.Inputs[0].InputData = []byte{123} }},
		{"changed spent output", func(b *tg.Block) {
			b.Body.Inputs[0].RangeproofHash = make([]byte, 32)
			b.Body.Inputs[0].RangeproofHash[0]++
		}},
		{"wrong input root", func(b *tg.Block) { b.Header.InputMr = make([]byte, 32) }},
		{"wrong output root", func(b *tg.Block) { b.Header.BlockOutputMr = make([]byte, 32) }},
		{"rehashed output", func(b *tg.Block) {
			o := b.Body.Outputs[0]
			o.MinimumValuePromise++
			hash, e := txhash.New(0).Output(o)
			if e != nil {
				t.Fatal(e)
			}
			o.Hash = hash[:]
			o.PaymentReference = nil
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := publicPeer(t, 0, 1, 1, nil).block(0)
			p, err := projectPayments(0, true, b)
			if err != nil || len(p.Spent) != 253 || len(p.Created) != 674 {
				t.Fatal(err)
			}
			test.edit(b)
			if _, e := projectPayments(0, true, b); e == nil {
				t.Fatalf("accepted %s", test.name)
			}
		})
	}
}
