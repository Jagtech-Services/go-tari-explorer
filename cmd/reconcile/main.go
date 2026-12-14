// Command reconcile streams a read-only comparison with one independent
// archival base node. It never uses the indexer's default DSN or node list.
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
	"strings"
	"syscall"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/reconcile"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}

func run(ctx context.Context, args []string, out, stderr io.Writer) int {
	var o reconcile.Options
	f := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	// Never expose a DSN, an invalid flag value or a driver message.
	f.SetOutput(io.Discard)
	f.StringVar(&o.Archive, "archive", "", "One trusted archival gRPC host:port (required)")
	f.StringVar(&o.HeaderWitness, "header-witness", "", "Optional distinct synchronized gRPC host:port for header and target corroboration (may be pruned)")
	network := f.Uint64("network", 0, "Network byte: MainNet 0, LocalNet 16, Esmeralda 38 (required)")
	f.StringVar(&o.Genesis, "genesis-hash", os.Getenv("TARI_EXPLORER_GENESIS_HASH"), "Optional trusted 64-character genesis hash")
	f.BoolVar(&o.Independent, "independent", false, "I verified independent operation and sourcing of this archive")
	f.BoolVar(&o.AllowSameSource, "allow-same-source", false, "Explicit diagnostic comparison, never qualifies as independent")
	f.BoolVar(&o.AllowUnsyncedLocalNet, "allow-unsynced-localnet", false, "Allow unsynchronized LocalNet fixtures only")
	f.BoolVar(&o.Full, "full", false, "Require genesis through the verified database checkpoint")
	f.Uint64Var(&o.From, "from", 0, "First height of an explicit range, inclusive")
	f.Uint64Var(&o.To, "to", 0, "Last height of an explicit range, inclusive (0 means genesis)")
	f.Uint64Var(&o.BatchSize, "batch-size", reconcile.MaxBatch, "Heights per archive request (1–20)")
	f.BoolVar(&o.Prefetch, "prefetch", false, "Fetch the next page concurrently (up to two pages, requires zero batch interval)")
	f.BoolVar(&o.SplitOnTimeout, "split-on-timeout", false, "After three archive timeouts, retry sequential halves (two split levels maximum)")
	f.DurationVar(&o.BatchInterval, "batch-interval", 0, "Delay between completed batches and the next archive request (e.g. 250ms)")
	f.DurationVar(&o.ArchiveTimeout, "archive-timeout", nodeclient.DefaultArchiveTimeout, "Deadline for each archive body page including headers and targets (maximum 30s)")
	timeout := f.Duration("timeout", 24*time.Hour, "Total deadline for database, archive and comparison")
	err := f.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(stderr, "reconcile -archive host:port [-header-witness host:port] [-prefetch] [-split-on-timeout] -network N (-independent | -allow-same-source) (-full | -from H -to H)")
		fmt.Fprintln(stderr, "Set TARI_EXPLORER_POSTGRES_DSN explicitly. Writes a JSONL manifest to stdout.")
		f.SetOutput(stderr)
		f.PrintDefaults()
		return 0
	}
	has := map[string]bool{}
	f.Visit(func(v *flag.Flag) { has[v.Name] = true })
	if err != nil || f.NArg() != 0 || !has["network"] || *network > 255 || *timeout <= 0 || o.ArchiveTimeout <= 0 || has["header-witness"] && o.HeaderWitness == "" || o.Full && (has["from"] || has["to"]) || !o.Full && (!has["from"] || !has["to"]) {
		fmt.Fprintln(stderr, "reconcile: invalid arguments, see -help")
		return 2
	}
	o.Network = uint32(*network)
	hosts := config.NodeGRPCHosts()
	if err := o.Validate(hosts); err != nil {
		fmt.Fprintln(stderr, "reconcile:", err)
		return 2
	}
	dsn := os.Getenv("TARI_EXPLORER_POSTGRES_DSN")
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintln(stderr, "reconcile: TARI_EXPLORER_POSTGRES_DSN is required")
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	d, err := db.Connect(ctx, dsn)
	if err != nil {
		_ = json.NewEncoder(out).Encode(map[string]any{"type": "summary", "matched": false, "complete": false, "qualified": false, "error": "database unavailable"})
		fmt.Fprintln(stderr, "reconcile: database unavailable")
		return 1
	}
	defer d.Close()
	if err := reconcile.Compare(ctx, d, o, hosts, out); err != nil {
		fmt.Fprintln(stderr, "reconcile:", err)
		return 1
	}
	return 0
}
