package reconcile

import "testing"

func TestC29Edges(t *testing.T) {
	// SipHash block vectors from the pinned Tari implementation and an
	// independent calculation for the uncombined last word.
	for _, tc := range []struct {
		key      [4]uint64
		id, want uint64
	}{
		{[4]uint64{1, 2, 3, 4}, 10, 1182162244994096396},
		{[4]uint64{1, 2, 3, 4}, 63, 10785499898641454845},
		{[4]uint64{1, 2, 3, 4}, 123, 11303676240481718781},
		{[4]uint64{9, 7, 6, 7}, 12, 4886136884237259030},
	} {
		if got := c29Edge(tc.key, tc.id); got != tc.want {
			t.Errorf("edge %d: got %d, want %d", tc.id, got, tc.want)
		}
	}
}

func TestC29GraphTransition(t *testing.T) {
	for _, tc := range []struct {
		network uint32
		fork    uint64
	}{{0, 350_000}, {38, 900_000}} {
		if c29Bipartite(tc.network, tc.fork-1) || !c29Bipartite(tc.network, tc.fork) {
			t.Fatalf("network %d transition at %d", tc.network, tc.fork)
		}
	}
	if !c29Bipartite(16, 0) {
		t.Fatal("LocalNet should separate endpoints from genesis")
	}
	var merged, separate [c29Edges][2]uint32
	for i := range merged {
		merged[i] = [2]uint32{uint32(i), uint32((i + 1) % c29Edges)}
	}
	for i := uint32(0); i < c29Edges/2; i++ {
		separate[2*i] = [2]uint32{i, i}
		separate[2*i+1] = [2]uint32{(i + 1) % (c29Edges / 2), i}
	}
	if checkC29Cycle(merged, false) != nil || checkC29Cycle(merged, true) == nil {
		t.Fatal("shared vertex IDs require legacy rules")
	}
	if checkC29Cycle(separate, true) != nil || checkC29Cycle(separate, false) == nil {
		t.Fatal("opposite sides of the graph should have distinct IDs")
	}
	// Two components of degree two still cannot form the required cycle.
	separate[19][0], separate[41][0] = separate[41][0], separate[19][0]
	if checkC29Cycle(separate, true) == nil {
		t.Fatal("accepted two disjoint cycles")
	}
}

func TestC29Encoding(t *testing.T) {
	proof := make([]byte, 153)
	for _, b := range [][]byte{nil, proof[:152], proof, append(proof, 0)} {
		if checkC29([32]byte{}, 0, b, true) == nil {
			t.Fatalf("accepted invalid or repeated edges (%d bytes)", len(b))
		}
	}
}
