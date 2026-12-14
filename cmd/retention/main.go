// Command retention previews or removes one bounded batch from a single
// optional observation feed. No default schedule and no implicit database.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
)

const usage = `retention -feed mempool|templates -before RFC3339 [-batch 1000] [-apply]
Set TARI_EXPLORER_POSTGRES_DSN explicitly. No migrations are performed.
Specify a fixed cutoff at least 24 hours ago (UTC or numeric offset, microsecond precision).
Preview is read-only. -apply permanently deletes one batch of 1 to 10000 eligible observations.
Review docs/retention.md and verify a restorable backup before using -apply.`

var cutoffSyntax = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func parse(args []string, now time.Time) (db.RetentionRequest, error) {
	var r db.RetentionRequest
	// Reject repeated arguments instead of silently using the last feed,
	// cutoff or destructive mode. Never echo an unknown argument or value.
	seen := make(map[string]bool)
	for _, arg := range args {
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		name, _, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if seen[name] {
			return r, db.ErrRetentionRequest
		}
		seen[name] = true
	}
	flags := flag.NewFlagSet("retention", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&r.Feed, "feed", "", "")
	before := flags.String("before", "", "")
	r.Batch = db.DefaultRetentionBatch
	flags.Func("batch", "", func(v string) error {
		n, err := strconv.ParseUint(v, 10, 16)
		if err != nil {
			return db.ErrRetentionRequest
		}
		r.Batch = int(n)
		return nil
	})
	flags.BoolVar(&r.Apply, "apply", false, "")
	if err := flags.Parse(args); err != nil {
		return r, err
	}
	if flags.NArg() != 0 || !cutoffSyntax.MatchString(*before) {
		return r, db.ErrRetentionRequest
	}
	t, err := time.Parse(time.RFC3339Nano, *before)
	if err != nil {
		return r, db.ErrRetentionRequest
	}
	r.Before = t.UTC()
	return r, r.Validate(now)
}

func run(ctx context.Context, args []string, dsn string, out, diag io.Writer) int {
	request, err := parse(args, time.Now())
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(out, usage)
		return 0
	}
	if err != nil {
		fmt.Fprintln(diag, usage)
		return 2
	}
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintln(diag, "retention: TARI_EXPLORER_POSTGRES_DSN is required")
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	database, err := db.Connect(ctx, dsn)
	if err != nil {
		fmt.Fprintln(diag, "retention: database connection failed")
		return 1
	}
	defer database.Close()
	result, err := database.RetainObservations(ctx, request)
	if err != nil {
		fmt.Fprintln(diag, "retention: batch unconfirmed. Check schema, checkpoint, clocks, locks and database availability. Preview before retrying.")
		return 1
	}
	if err := json.NewEncoder(out).Encode(result); err != nil {
		fmt.Fprintln(diag, "retention: result output failed. The transaction completed. Preview before retrying.")
		return 1
	}
	return 0
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv("TARI_EXPLORER_POSTGRES_DSN"), os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}
