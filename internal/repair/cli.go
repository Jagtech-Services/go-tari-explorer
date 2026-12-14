package repair

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Jagtech-Services/go-tari-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

// Main shares the range, validation and exit semantics of every repair.
// Earlier successful batches remain committed on failure. The reported
// failing batch can be retried safely, including after a process restart.
func Main(field Field) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, field, os.Args[1:]); err != nil {
		if err == flag.ErrHelp {
			return
		}
		log.Fatalf("%s: %v", field, err)
	}
}

func run(ctx context.Context, field Field, args []string) error {
	flags := flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	dsn := config.PostgresDSNFlag(flags)
	var hosts string
	var local bool
	size := uint64(1000)
	archiveTimeout := nodeclient.DefaultArchiveTimeout
	if field == Adjusted {
		flags.DurationVar(&archiveTimeout, "archive-timeout", archiveTimeout, "Deadline per verified body page from a pinned node (maximum 30s)")
	}
	if field != PoolTag {
		size = bodyPageSize
		flags.StringVar(&hosts, "base-node-grpc-hosts", strings.Join(config.NodeGRPCHosts(), ","), "Comma-separated base-node gRPC host:port targets")
		flags.BoolVar(&local, "allow-unsynced-localnet", false, "Allow a peerless LocalNet fixture (network 16 only)")
	}
	flags.Uint64Var(&size, "batch-size", size, "Heights per atomic batch (1–1000)")
	from := flags.Uint64("from", 0, "Starting height, inclusive (default first indexed height)")
	to := flags.Uint64("to", 0, "Ending height, inclusive (0 uses the indexed tip at startup)")
	dry := flags.Bool("dry-run", false, "Report changes without writing them")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || size == 0 || size > 1000 {
		return fmt.Errorf("expected named flags and a batch size of 1–1000")
	}
	if archiveTimeout <= 0 || archiveTimeout > nodeclient.MaxArchiveTimeout {
		return fmt.Errorf("archive timeout must be positive and at most %s", nodeclient.MaxArchiveTimeout)
	}
	d, err := db.Connect(ctx, *dsn)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.CheckSchema(ctx); err != nil {
		return err
	}
	state, err := d.ChainState(ctx)
	if err != nil {
		return err
	}
	start := state.Start
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "from" {
			start = *from
		}
	})
	end := *to
	if end == 0 {
		end = state.Height
	}
	if err := checkRange(state, start, end); err != nil {
		return err
	}
	var client *nodeclient.Client
	if field != PoolTag {
		client, err = nodeclient.New(config.ParseHostList(hosts))
		if err != nil {
			return err
		}
		defer client.Close()
		client.AllowUnsyncedLocalNet = local
		client.ArchiveTimeout = archiveTimeout
	}
	var scanned, changed uint64
	for lo := start; lo <= end; {
		hi := min(end, lo+size-1) // end is a verified Postgres BIGINT height
		n, c, err := RunBatch(ctx, d, client, field, lo, hi, *dry)
		if err != nil {
			return fmt.Errorf("batch [%d,%d] failed after %d scanned, %d changes (dry-run=%t): %w", lo, hi, scanned, changed, *dry, err)
		}
		scanned += uint64(n)
		changed += uint64(c)
		log.Printf("%s [%d,%d]: scanned=%d changed=%d unchanged=%d dry-run=%t", field, lo, hi, scanned, changed, scanned-changed, *dry)
		lo = hi + 1
	}
	return nil
}
