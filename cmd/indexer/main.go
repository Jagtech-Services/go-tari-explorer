// Command indexer walks Tari base-node blocks and persists pool-attributed summaries
// into Postgres. Supports both a one-shot backfill and a "follow the tip" mode.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/indexer"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
)

func main() {
	postgresDSN := config.PostgresDSNFlag(flag.CommandLine)
	nodeHosts := flag.String("base-node-grpc-hosts", envOrJoin("TARI_EXPLORER_NODE_HOSTS", config.NodeGRPCHosts()), "Comma-separated list of base-node GRPC host:port targets")
	mode := flag.String("mode", "follow", `Indexing mode: backfill, follow (default) or audit (read-only local consistency check)`)
	from := flag.Uint64("from", 0, "Inclusive backfill start or first follow height on an empty database")
	to := flag.Uint64("to", 0, "Backfill mode: ending height (inclusive). 0 (default) means \"current chain tip\"")
	size := flag.Uint64("batch-size", indexer.BatchSize, "Heights per verified node request (1–20)")
	prefetch := flag.Bool("prefetch", false, "Backfill only: read one page ahead on a single unpruned archive during append")
	archiveTimeout := flag.Duration("archive-timeout", nodeclient.DefaultArchiveTimeout, "Backfill only: deadline per verified page from a pinned node (maximum 30s)")
	followRetry := flag.Duration("follow-retry-timeout", indexer.DefaultFollowRetryTimeout, "Follow only: total budget for one retry after verified page timeout (0 disables, >2s through 30s)")
	pollInterval := flag.Duration("poll-interval", 30*time.Second, "Follow mode: how often to check for new blocks")
	network := flag.String("network", os.Getenv("TARI_EXPLORER_NETWORK"), "Expected Tari network byte, decimal (0 MainNet, 16 LocalNet, 38 Esmeralda)")
	genesis := flag.String("genesis-hash", os.Getenv("TARI_EXPLORER_GENESIS_HASH"), "Trusted 64-character hex genesis hash. Set this or -network")
	allow, err := nodeclient.AllowUnsyncedLocalNetFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	allowLocal := flag.Bool("allow-unsynced-localnet", allow, "Allow a peerless LocalNet fixture only after checking its network byte")
	depth := flag.Uint64("max-reorg-depth", indexer.DefaultMaxReorgDepth, "Maximum covered suffix to replace automatically (0 disables, maximum 1000)")
	flag.Parse()
	if *size == 0 || *size > indexer.BatchSize || *archiveTimeout <= 0 || *archiveTimeout > nodeclient.MaxArchiveTimeout ||
		*mode != "backfill" && (*prefetch || *archiveTimeout != nodeclient.DefaultArchiveTimeout) {
		log.Fatal("indexer: invalid batch size, prefetch or archive timeout for this mode")
	}
	if err := indexer.ValidateFollowRetryTimeout(*followRetry); err != nil {
		log.Fatal(err)
	}
	if *mode != "follow" && *followRetry != indexer.DefaultFollowRetryTimeout {
		log.Fatal("indexer: -follow-retry-timeout requires follow mode")
	}
	if *depth > indexer.MaxReorgDepthLimit || *pollInterval <= 0 {
		log.Fatal("indexer: invalid reorg depth or polling interval")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	database, err := db.Connect(ctx, *postgresDSN)
	if err != nil {
		log.Fatal("indexer: database connection failed")
	}
	defer database.Close()

	if *mode == "audit" {
		state, err := database.AuditCoverage(ctx)
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("indexer: consistent local interval [%d,%d] hash=%s revision=%d", state.Start, state.Height, state.Hash, state.Revision)
		return
	}
	if *mode != "backfill" && *mode != "follow" {
		log.Fatal("indexer: unknown mode")
	}
	expected, err := nodeclient.ParseIdentity(*network, *genesis)
	if err != nil {
		log.Fatal(err)
	}

	trusted, err := indexer.ResolveGenesis(expected, *genesis)
	if err != nil {
		log.Fatal(err)
	}
	hosts := config.ParseHostList(*nodeHosts)
	node, err := nodeclient.New(hosts)
	if err != nil {
		log.Fatalf("indexer: %v", err)
	}
	defer node.Close()
	node.ExpectedNetwork = expected
	node.AllowUnsyncedLocalNet = *allowLocal
	if *mode == "backfill" {
		node.ArchiveTimeout = *archiveTimeout
	}

	if err := database.Migrate(ctx); err != nil {
		log.Fatalf("indexer: migrate: %v", err)
	}

	ix := indexer.New(node, database)
	ix.GenesisHash = trusted
	ix.PageSize = *size
	ix.Prefetch = *prefetch
	ix.FollowRetryTimeout = *followRetry
	ix.MaxReorgDepth = *depth
	ix.BootstrapHeight = *from

	switch *mode {
	case "backfill":
		if *to == 0 {
			err = ix.BackfillToTip(ctx, *from)
		} else {
			err = ix.Backfill(ctx, *from, *to)
		}
		if err != nil {
			log.Fatalf("indexer: backfill: %v", err)
		}
		log.Printf("indexer: backfill complete")
	case "follow":
		log.Printf("indexer: following tip (poll interval %s, peers %d, maximum rollback %d)", *pollInterval, len(hosts), *depth)
		if err := ix.Follow(ctx, *pollInterval); err != nil && ctx.Err() == nil {
			log.Fatalf("indexer: follow: %v", err)
		}
		log.Printf("indexer: shutting down")
	default:
		log.Fatalf("indexer: unknown -mode %q (want \"backfill\" or \"follow\")", *mode)
	}
}

// envOrJoin returns the raw env var if set (so the flag's default reflects it verbatim,
// comma-separated string form), else re-joins the already-parsed default host list -
// this keeps -base-node-grpc-hosts's displayed default useful in `-h` output either way.
func envOrJoin(envVar string, defaultHosts []string) string {
	if v := os.Getenv(envVar); v != "" {
		return v
	}
	joined := ""
	for i, h := range defaultHosts {
		if i > 0 {
			joined += ","
		}
		joined += h
	}
	return joined
}
