package config

import "flag"

// PostgresDSNFlag preserves flag > environment > local default precedence.
// Keep the resolved DSN outside the flag's printable default and value. Help
// and parse errors both cause the flag package to render usage automatically.
func PostgresDSNFlag(fs *flag.FlagSet) *string {
	dsn := PostgresDSN()
	fs.Func("postgres-dsn", "Postgres connection `string` (env TARI_EXPLORER_POSTGRES_DSN)", func(v string) error {
		dsn = v
		return nil
	})
	return &dsn
}
