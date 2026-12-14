package main

import (
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

func TestIdentity(t *testing.T) {
	genesis := strings.Repeat("aF", 32)
	for _, tc := range []struct {
		network, genesis string
		want             int
		valid            bool
	}{
		{"", "", -1, false},
		{"0", "", 0, true},
		{"16", genesis, 16, true},
		{"", genesis, -1, true},
		{"256", "", -1, false},
		{"-1", "", -1, false},
		{"mainnet", "", -1, false},
		{"0", genesis[:62], -1, false},
		{"", strings.Repeat("gg", 32), -1, false},
	} {
		got, err := nodeclient.ParseIdentity(tc.network, tc.genesis)
		if (err == nil) != tc.valid || (got == nil) != (tc.want < 0) || (got != nil && int(*got) != tc.want) {
			t.Errorf("identity(%q,%q) returned network=%v err=%v", tc.network, tc.genesis, got, err)
		}
	}
}
