package db

import (
	"strings"
	"testing"
)

func TestRejectChildrenWithoutCheckpoint(t *testing.T) {
	ctx := t.Context()
	base := openTestDB(t)
	for _, tc := range []struct{ table, insert string }{
		{"kernels", "INSERT INTO kernels(block_height,kernel_index) VALUES (42,0)"},
		{"outputs", "INSERT INTO outputs(block_height,output_index) VALUES (42,0)"},
		{"block_kernels", "INSERT INTO block_kernels(block_height) VALUES (42)"},
		{"output_spends", "INSERT INTO output_spends(block_height,input_index,output_hash) VALUES (42,0,decode(repeat('a0',32),'hex'))"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			d := isolatedSchema(t, base)
			if err := d.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			// Model an interrupted data restore before its foreign keys are installed.
			// This test never modifies the parent schema or requires superuser privileges.
			if _, err := d.Pool.Exec(ctx, "ALTER TABLE "+tc.table+" DROP CONSTRAINT "+tc.table+"_block_height_fkey"); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Pool.Exec(ctx, tc.insert); err != nil {
				t.Fatal(err)
			}
			if _, err := d.ServingState(ctx); err == nil {
				t.Error("orphan-only index served as empty")
			}
			// Publishing the first block would erase the unmatched row at the same height.
			if err := d.Publish(ctx, ChainState{}, []IndexedBlock{fixture(42, "b", "a")}, nil, "g", "01"); err == nil || !strings.Contains(err.Error(), "unverified rows") {
				t.Errorf("expected bootstrap refusal, got %v", err)
			}
			if st, err := d.ChainState(ctx); err != nil || st.Initialized {
				t.Fatalf("checkpoint changed: %+v, %v", st, err)
			}
			var count int
			if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM "+tc.table+" WHERE block_height=42").Scan(&count); err != nil || count != 1 {
				t.Fatalf("orphan count %d: %v", count, err)
			}
		})
	}
}
