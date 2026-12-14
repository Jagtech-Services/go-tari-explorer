package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestInvalidInputsDoNotDialOrPrintCredentials(t *testing.T) {
	t.Setenv("TARI_EXPLORER_POSTGRES_DSN", "postgres://user:never-print-me@invalid:5432/ignored")
	t.Setenv("TARI_EXPLORER_GENESIS_HASH", "")
	t.Setenv("TARI_EXPLORER_NODE_HOSTS", "index.invalid:1")
	base := []string{"-archive", "archive.invalid:1", "-network", "0", "-independent"}
	for _, args := range [][]string{
		nil, {"-help"}, {"-postgres-dsn=never-print-me"},
		{"-full", "-network", "0", "-independent"},
		{"-archive", "archive.invalid:1", "-full", "-independent"},
		{"-archive", "archive.invalid:1", "-network", "0", "-full"},
		{"-archive", "index.invalid:1", "-network", "0", "-full", "-independent"},
		append(base, "-full", "-to=0"),
		append(base, "-from=1"), append(base, "-to=0"), append(base, "-from=1", "-to=0"),
		append(base, "-full", "-batch-size=0"), append(base, "-full", "-batch-size=21"),
		append(base, "-full", "-batch-interval=-1s"), append(base, "-full", "-batch-interval=invalid"),
		append(base, "-full", "-prefetch", "-batch-interval=1ns"), append(base, "-full", "-prefetch=invalid"),
		append(base, "-full", "-split-on-timeout=invalid"),
		append(base, "-full", "-allow-same-source"), append(base, "-full", "-timeout=0"),
		append(base, "-full", "-allow-unsynced-localnet"), append(base, "-network=never-print-me"),
		append(base, "-full", "-archive-timeout=0"), append(base, "-full", "-archive-timeout=31s"),
		append(base, "-full", "-header-witness="),
		append(base, "-full", "-header-witness=ARCHIVE.invalid.:01"),
		append(base, "-full", "-header-witness=never-print-me@private:1"),
	} {
		var out, err bytes.Buffer
		code := run(t.Context(), args, &out, &err)
		want := 2
		if len(args) == 1 && args[0] == "-help" {
			want = 0
		}
		if code != want || out.Len() != 0 || strings.Contains(err.String(), "never-print-me") {
			t.Fatalf("args %v code %d output %q err %q", args, code, out.String(), err.String())
		}
	}
}

func TestUnavailableDatabaseRedactsDriverErrors(t *testing.T) {
	t.Setenv("TARI_EXPLORER_POSTGRES_DSN", "postgres://user:never-print-me@host:not-an-integer/ignored")
	t.Setenv("TARI_EXPLORER_GENESIS_HASH", "")
	var out, err bytes.Buffer
	code := run(t.Context(), []string{"-archive", "archive.invalid:1", "-network=38", "-allow-same-source", "-from=0", "-to=0"}, &out, &err)
	if code != 1 || strings.Contains(out.String()+err.String(), "never-print-me") || !strings.Contains(out.String(), `"qualified":false`) {
		t.Fatalf("code %d output %s err %s", code, out.String(), err.String())
	}
}
