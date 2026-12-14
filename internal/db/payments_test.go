package db

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/txhash"
	"github.com/jackc/pgx/v5"
)

func receiptBlock(h uint64, id byte, parent string) IndexedBlock {
	header := bytes.Repeat([]byte{id}, 32)
	row := fixture(h, hex.EncodeToString(header), parent)
	row.Block.Timestamp = 1700000000 + int64(h)
	row.Outputs[0].OutputType = 1
	row.Outputs[0].Commitment = bytes.Repeat([]byte{id + 32}, 32)
	hash := bytes.Repeat([]byte{id + 1}, 32)
	ref := txhash.PaymentReference([32]byte(header), [32]byte(hash))
	row.Payments = &PaymentIndex{Created: []Receipt{{Reference: ref[:], OutputHash: hash, Minimum: math.MaxUint64}}}
	return row
}

func TestIndexedPaymentForkAndRollback(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	a := receiptBlock(0, 1, strings.Repeat("0", 64))
	b := receiptBlock(1, 2, a.Block.Hash)
	receipt := a.Payments.Created[0]
	b.Payments.Spent = [][]byte{receipt.OutputHash}
	genesis := a.Block.Hash
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{a, b}, nil, genesis, "10"); err != nil {
		t.Fatal(err)
	}
	before, err := d.AuditCoverage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first, e := d.PaymentStart(ctx, before); e != nil || first == nil || *first != 0 {
		t.Fatalf("bad genesis coverage %v %v", first, e)
	}
	requireSpent := func(want bool) {
		t.Helper()
		got, err := d.FindPaymentByReference(ctx, receipt.Reference)
		if err != nil || got.Height != 0 || got.Minimum != math.MaxUint64 || !bytes.Equal(got.Commitment, a.Outputs[0].Commitment) || !bytes.Equal(got.OutputHash, receipt.OutputHash) ||
			(got.SpentHeight != nil) != want || want && (*got.SpentHeight != 1 || hex.EncodeToString(got.SpentHash) != b.Block.Hash || *got.SpentTimestamp != uint64(b.Block.Timestamp)) {
			t.Fatalf("expected spent=%v, got %+v %v", want, got, err)
		}
	}
	requireSpent(true)
	page, err := d.ReconciliationBatch(ctx, before, 0, 1)
	if err != nil || page[0].Payments.Created[0].Minimum != math.MaxUint64 || !bytes.Equal(page[1].Payments.Spent[0], receipt.OutputHash) {
		t.Fatalf("round trip: %v", err)
	}
	c := receiptBlock(1, 3, a.Block.Hash)
	fork := uint64(1)
	if _, err = d.Pool.Exec(ctx, `ALTER TABLE output_spends ADD CONSTRAINT reject_payment CHECK (false) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	c.Payments.Spent = [][]byte{receipt.OutputHash}
	err = d.Publish(ctx, before, []IndexedBlock{c}, &fork, genesis, "11")
	if _, e := d.Pool.Exec(ctx, `ALTER TABLE output_spends DROP CONSTRAINT reject_payment`); e != nil {
		t.Fatal(e)
	}
	if err == nil || !strings.Contains(err.Error(), "reject_payment") {
		t.Fatalf("failed to exercise spend rollback: %v", err)
	}
	requireSpent(true)
	if err = d.ReadSnapshot(ctx, func(ctx context.Context) error {
		c.Payments.Spent = nil
		requireOld := func() error {
			got, e := d.FindPaymentByReference(ctx, receipt.Reference)
			if e != nil {
				return e
			}
			if got.SpentHeight == nil {
				return errors.New("reader crossed a fork")
			}
			return nil
		}
		if e := requireOld(); e != nil {
			return e
		}
		if e := d.Publish(ctx, before, []IndexedBlock{c}, &fork, genesis, "11"); e != nil {
			return e
		}
		return requireOld()
	}); err != nil {
		t.Fatal(err)
	}
	requireSpent(false)
	if _, err = d.FindPaymentByReference(ctx, b.Payments.Created[0].Reference); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("orphan payment still visible: %v", err)
	}
	if _, err = d.AuditCoverage(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPaymentIndexPartialUpgradeAndCorruption(t *testing.T) {
	d := openTestDB(t)
	ctx := t.Context()
	a := receiptBlock(7, 4, "prev")
	b := receiptBlock(8, 5, a.Block.Hash)
	c := receiptBlock(9, 6, b.Block.Hash)
	b.Payments = nil
	c.Payments.Spent = [][]byte{a.Payments.Created[0].OutputHash}
	if err := d.Publish(ctx, ChainState{}, []IndexedBlock{a, b, c}, nil, "g", "13"); err != nil {
		t.Fatal(err)
	}
	s, err := d.AuditCoverage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want uint64) {
		v, e := d.PaymentStart(ctx, s)
		if e != nil || v == nil || *v != want {
			t.Fatalf("payment suffix start %v %v, want %d", v, e, want)
		}
	}
	check(9)
	b = receiptBlock(8, 5, a.Block.Hash)
	if err = d.Publish(ctx, s, []IndexedBlock{b}, nil, "g", "13"); err != nil {
		t.Fatal(err)
	}
	s, err = d.AuditCoverage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	check(7)
	if _, err = d.Pool.Exec(ctx, "DELETE FROM output_spends WHERE block_height=9"); err != nil {
		t.Fatal(err)
	}
	if _, e := d.AuditCoverage(ctx); e == nil {
		t.Fatal("restore audit missed a missing spend")
	}
	if _, e := d.ReconciliationBatch(ctx, s, 7, 9); e == nil {
		t.Fatal("reconciliation ignored missing spend")
	}
	if _, e := d.Pool.Exec(ctx, `UPDATE outputs SET output_hash=decode(repeat('cc',32),'hex') WHERE block_height=7`); e != nil {
		t.Fatal(e)
	}
	if _, e := d.FindPaymentByReference(ctx, a.Payments.Created[0].Reference); !errors.Is(e, ErrStaleChain) {
		t.Fatalf("corrupt binding accepted: %v", e)
	}
}

func TestPaymentProjectionFields(t *testing.T) {
	for _, change := range []func(*IndexedBlock){
		func(row *IndexedBlock) { row.Payments.Created = nil },
		func(row *IndexedBlock) { row.Payments.Created[0].Reference[31] ^= 1 },
		func(row *IndexedBlock) { row.Payments.Created[0].OutputHash[31] ^= 1 },
		func(row *IndexedBlock) { row.Payments.Spent = [][]byte{make([]byte, 31)} },
		func(row *IndexedBlock) { row.Outputs[0].Commitment = nil },
		func(row *IndexedBlock) { row.Block.Hash = "short" },
	} {
		row := receiptBlock(12, 3, "parent")
		change(&row)
		if err := row.validatePayments(); err == nil {
			t.Fatal("invalid payment details accepted")
		}
	}
}
func TestPaymentMigrationAndRollback(t *testing.T) {
	ctx := t.Context()
	d := isolatedSchema(t, openTestDB(t))
	installBefore(t, d, "0014")
	if _, e := d.Pool.Exec(ctx, `INSERT INTO blocks(height,hash,prev_hash,"timestamp",pow_algo) VALUES (7,'old','',123,'RXM');
 INSERT INTO outputs(block_height,output_index) VALUES(7,0)`); e != nil {
		t.Fatal(e)
	}
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if e := d.Pool.QueryRow(ctx, `SELECT payment_input_count IS NULL AND payment_reference IS NULL AND output_hash IS NULL AND minimum_value_promise IS NULL FROM blocks JOIN outputs ON block_height=height WHERE height=7`).Scan(&ok); e != nil || !ok {
		t.Fatal("legacy rows acquired fabricated coverage", e)
	}
	down, e := os.ReadFile("migrations/0014_payment_index.down.sql")
	if e != nil {
		t.Fatal(e)
	}
	rollback := func() error {
		return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error {
			if _, e := tx.Exec(ctx, string(down)); e != nil {
				return e
			}
			_, e := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE version='0014_payment_index'")
			return e
		})
	}
	if e := rollback(); e != nil {
		t.Fatal(e)
	}
	if e := d.CheckSchema(ctx); e == nil {
		t.Fatal("accepted previous schema")
	}
	if e := d.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	if _, e := d.Pool.Exec(ctx, "UPDATE blocks SET payment_input_count=0"); e != nil {
		t.Fatal(e)
	}
	if e := rollback(); e == nil || !strings.Contains(e.Error(), "payment index populated") {
		t.Fatalf("rollback guard failed: %v", e)
	}
	if e := d.CheckSchema(ctx); e != nil {
		t.Fatal(e)
	}
	if _, e := d.Pool.Exec(ctx, "DROP INDEX outputs_payment_reference"); e != nil {
		t.Fatal(e)
	}
	if e := d.CheckSchema(ctx); e == nil {
		t.Fatal("missing lookup index accepted")
	}
}
