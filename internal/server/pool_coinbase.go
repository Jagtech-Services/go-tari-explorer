package server

import (
	"encoding/hex"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolattr"
)

// Never interpret bytes on standard outputs as a coinbase identifier.
func coinbaseSuffix(o db.Output) string {
	if o.OutputType != 1 {
		return ""
	}
	_, suffix := poolattr.SplitExtra(o.CoinbaseExtra)
	return suffix
}

func (o outputView) CoinbaseSuffixDisplay() string { return coinbaseSuffix(o.Output) }

// Display the original label independently of the block's resolved pool.
// Showing binary bytes in hex avoids silently merging two printable fragments.
func (o outputView) CoinbaseLabelDisplay() string {
	if o.OutputType != 1 {
		return "—"
	}
	base, _ := poolattr.SplitExtra(o.CoinbaseExtra)
	if len(base) == 0 {
		return "—"
	}
	for _, b := range base {
		if b < 0x20 || b > 0x7e {
			return "0x" + hex.EncodeToString(base)
		}
	}
	return string(base)
}
