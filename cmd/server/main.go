// Command server runs the go-tari-explorer read-only HTTP UI: a paginated blocks list,
// a per-block detail page (including per-kernel/per-output breakdown), transaction
// search, and a live transaction-state check, rendered server-side from the Postgres
// tables the indexer populates plus live GRPC calls to a configured base node.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/Jagtech-Services/go-tari-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-explorer/internal/nodeclient"
	"github.com/Jagtech-Services/go-tari-explorer/internal/poolstats"
	"github.com/Jagtech-Services/go-tari-explorer/internal/server"
	"github.com/Jagtech-Services/go-tari-explorer/internal/txsearch"
)

const shutdownTimeout = 10 * time.Second

func main() {
	postgresDSN := config.PostgresDSNFlag(flag.CommandLine)
	httpAddr := flag.String("http-addr", config.HTTPListenAddr(), "HTTP listen address (env: TARI_EXPLORER_HTTP_ADDR)")
	poolStatsBaseURL := flag.String("pool-stats-base-url", config.PoolStatsBaseURL(), "Base URL of the nodejs-pool stats API (env: TARI_EXPLORER_POOL_STATS_BASE_URL)")
	nodeHostsFlag := flag.String("base-node-grpc-hosts", "", "Comma-separated base-node GRPC host:port list for live search/tx-state lookups (env: TARI_EXPLORER_NODE_HOSTS); overrides the env/default if set")
	readOnly := flag.Bool("read-only", false, "Check the existing schema without running migrations")
	indexOnly := flag.Bool("index-only", false, "Disable live node and external pool calls")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	database, err := db.Connect(ctx, *postgresDSN)
	if err != nil {
		log.Fatalf("server: %v", err)
	}
	defer database.Close()

	prepare := database.Migrate
	if *readOnly {
		prepare = database.CheckSchema
	}
	if err := prepare(ctx); err != nil {
		log.Fatalf("server: schema: %v", err)
	}

	nodeHosts := config.NodeGRPCHosts()
	if *nodeHostsFlag != "" {
		nodeHosts = config.ParseHostList(*nodeHostsFlag)
	}
	// Local lookup remains useful during outages and in index-only deployments.
	searcher := txsearch.New(database, nil)
	var node *nodeclient.Client
	if !*indexOnly && len(nodeHosts) > 0 {
		var err error
		node, err = nodeclient.NewConfigured(nodeHosts)
		if err != nil {
			log.Printf("server: search/mempool unavailable: %v", err)
			node = nil
		} else {
			node.SetGenesisSource(database.IndexGenesis)
			defer node.Close()
			searcher = txsearch.New(database, node)
		}
	}

	var poolStatsClient poolstats.PoolStatsProvider
	if !*indexOnly {
		poolStatsClient = poolstats.NewHTTPClient(*poolStatsBaseURL, nil)
	}
	srv, err := server.New(database, poolStatsClient, *poolStatsBaseURL, searcher, node)
	if err != nil {
		log.Fatalf("server: %v", err)
	}

	httpSrv := &http.Server{
		Addr:    *httpAddr,
		Handler: srv.Handler(),
		// Server-level timeouts, tunable via TARI_EXPLORER_HTTP_*_TIMEOUT (see
		// internal/config) - bound how long a slow/malicious client can hold a
		// connection open (Slowloris-class exposure), which matters now that this
		// server is reachable from the public internet, not just an internal VLAN.
		ReadHeaderTimeout: config.HTTPReadHeaderTimeout(),
		ReadTimeout:       config.HTTPReadTimeout(),
		WriteTimeout:      config.HTTPWriteTimeout(),
		IdleTimeout:       config.HTTPIdleTimeout(),
	}

	stopped := make(chan error, 1)
	log.Printf("server: listening on %s", *httpAddr)
	go func() { stopped <- httpSrv.ListenAndServe() }()
	select {
	case <-ctx.Done():
		shutdownCtx, stop := context.WithTimeout(context.Background(), shutdownTimeout)
		defer stop()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			log.Printf("server: drain: %v", err)
			_ = httpSrv.Close()
		}
		err = <-stopped
	case err = <-stopped:
	}
	if err != nil && err != http.ErrServerClosed {
		log.Fatalf("server: %v", err)
	}
}
