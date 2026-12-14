package config

import (
	"bytes"
	"flag"
	"strings"
	"testing"
)

func TestPostgresDSNFlag(t *testing.T) {
	const env = "postgres://127.0.0.1/env_marker"
	const override = "postgres://127.0.0.1/flag_marker"
	for _, tc := range []struct {
		name       string
		configured string
		args       []string
		want       string
		reject     bool
	}{
		{"fallback", "", nil, DefaultPostgresDSN, false},
		{"env", env, nil, env, false},
		{"override", env, []string{"-postgres-dsn", override}, override, false},
		{"help", env, []string{"-help"}, env, true},
		{"bad flag", env, []string{"-postgres-dsn=" + override, "-unexpected"}, override, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TARI_EXPLORER_POSTGRES_DSN", tc.configured)
			fs := flag.NewFlagSet("explorer", flag.ContinueOnError)
			var output bytes.Buffer
			fs.SetOutput(&output)
			dsn := PostgresDSNFlag(fs)
			if err := fs.Parse(tc.args); (err != nil) != tc.reject {
				t.Fatalf("unexpected parse result %v", err)
			}
			if *dsn != tc.want {
				t.Fatal("unexpected DSN precedence")
			}
			fs.PrintDefaults()
			f := fs.Lookup("postgres-dsn")
			if !strings.Contains(output.String(), "-postgres-dsn") || strings.Contains(output.String(), "postgres://") || f.DefValue != "" || f.Value.String() != "" {
				t.Fatal("DSN exposed or option missing from help")
			}
		})
	}
}
