package reconcile

import (
	"encoding/binary"
	"errors"
	"math/bits"

	"golang.org/x/crypto/blake2b"
)

const (
	c29Edges = 42
	c29Bits  = 29
	c29Mask  = (1 << c29Bits) - 1
)

// The C29 graph rules change independently of difficulty and header versions.
// These are the v6.3.0 activation heights. LocalNet starts with separate sides.
func c29Bipartite(network uint32, height uint64) bool {
	return network == 16 || network == 0 && height >= 350_000 || network == 38 && height >= 900_000
}

// Verify only the 42 supplied edges. Their digest alone determines the score,
// but the graph depends on both the mining hash and the header nonce.
func checkC29(mining [32]byte, nonce uint64, proof []byte, bipartite bool) error {
	if len(proof) != (c29Edges*c29Bits+7)/8 || proof[len(proof)-1]>>2 != 0 {
		return errors.New("invalid C29 length or padding")
	}
	var preimage [40]byte
	binary.BigEndian.PutUint64(preimage[:], nonce)
	copy(preimage[8:], mining[:])
	seed := blake2b.Sum256(preimage[:])
	var keys [4]uint64
	for i := range keys {
		keys[i] = binary.LittleEndian.Uint64(seed[i*8:])
	}

	var edges [c29Edges][2]uint32
	var buffer, previous uint64
	var available, pos int
	for i := range edges {
		for available < c29Bits {
			buffer |= uint64(proof[pos]) << available
			pos++
			available += 8
		}
		id := buffer & c29Mask
		if i != 0 && id <= previous {
			return errors.New("C29 edge IDs must increase strictly")
		}
		previous = id
		buffer >>= c29Bits
		available -= c29Bits
		edge := c29Edge(keys, id)
		edges[i] = [2]uint32{uint32(edge) & c29Mask, uint32(edge>>32) & c29Mask}
	}
	return checkC29Cycle(edges, bipartite)
}

// One connected degree-two graph with 42 vertices consumes all 42 edges.
// Legacy heights share endpoint IDs. Tagging V separates the two sides after activation.
func checkC29Cycle(edges [c29Edges][2]uint32, bipartite bool) error {
	adj := make(map[uint32][]uint32, c29Edges)
	for _, edge := range edges {
		u, v := edge[0], edge[1]
		if bipartite {
			v |= 1 << c29Bits
		}
		adj[u] = append(adj[u], v)
		adj[v] = append(adj[v], u)
	}
	for _, neighbors := range adj {
		if len(neighbors) != 2 {
			return errors.New("C29 vertex does not have degree two")
		}
	}
	stack := []uint32{edges[0][0]}
	for len(stack) != 0 {
		v := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		stack = append(stack, adj[v]...)
		delete(adj, v)
	}
	if len(adj) != 0 {
		return errors.New("disconnected C29 cycles")
	}
	return nil
}

// Tari's SipHash-2-4 block mode carries state across 64 sequential inputs.
// Each output except the last is combined with the last output of its block.
func c29Edge(keys [4]uint64, id uint64) uint64 {
	a, b, c, d := keys[0], keys[1], keys[2], keys[3]
	var selected uint64
	last := id | 63
	for j := id &^ 63; j <= last; j++ {
		d ^= j
		for r := 0; r < 6; r++ {
			if r == 2 {
				a ^= j
				c ^= 0xff
			}
			a += b
			c += d
			b = bits.RotateLeft64(b, 13) ^ a
			d = bits.RotateLeft64(d, 16) ^ c
			c += b
			a = bits.RotateLeft64(a, 32) + d
			b = bits.RotateLeft64(b, 17) ^ c
			d = bits.RotateLeft64(d, 21) ^ a
			c = bits.RotateLeft64(c, 32)
		}
		if j == id && j != last {
			selected = a ^ b ^ c ^ d
		}
	}
	return selected ^ a ^ b ^ c ^ d
}
