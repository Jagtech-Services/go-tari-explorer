# Operating a Tari explorer

## Prepare a network

Use separate service configuration, PostgreSQL databases, node lists and monitoring labels for each network. Keep the existing database and binary available during a migration. Test a restore in isolation before changing the serving stack.

| Setting | Expected value or default |
|---|---|
| `TARI_EXPLORER_POSTGRES_DSN` | PostgreSQL DSN. Avoid shell history and process arguments. The server can use a SELECT-only role with `-read-only`. |
| `TARI_EXPLORER_NETWORK` | Decimal byte. MainNet 0, Esmeralda 38, LocalNet 16. |
| `TARI_EXPLORER_GENESIS_HASH` | Trusted 64-character hex hash from an independent source. Configure both network and genesis where possible. At least one is required to index or enable live server and poller RPCs. |
| `TARI_EXPLORER_NODE_HOSTS` | Comma-separated gRPC addresses. Set explicitly. The development default does not guarantee historical bodies or method availability. |
| `TARI_EXPLORER_ALLOW_UNSYNCED_LOCALNET` | Leave unset in service. Only a LocalNet fixture can opt in. For repair commands use `-allow-unsynced-localnet` with a fixture. |
| `TARI_EXPLORER_HTTP_ADDR` | Defaults to `:8080`. Bind an appropriate interface explicitly. |
| `TARI_EXPLORER_HTTP_READ_HEADER_TIMEOUT`, `TARI_EXPLORER_HTTP_READ_TIMEOUT`, `TARI_EXPLORER_HTTP_WRITE_TIMEOUT`, `TARI_EXPLORER_HTTP_IDLE_TIMEOUT` | Go durations. See `internal/config/config.go` for defaults. Allow time for outstanding requests during termination. |
| `TARI_EXPLORER_POOL_STATS_BASE_URL` | External pool API base URL. Verify which pool and network it describes. `-index-only` disables all external calls by the server. |
| `TARI_EXPLORER_MEMPOOL_POLL_INTERVAL`, `TARI_EXPLORER_DIFFICULTY_POLL_INTERVAL`, `TARI_EXPLORER_TEMPLATE_DIFFICULTY_POLL_INTERVAL` | Defaults are 30s, 1s, 1s. Keep template polling well within the 15s display window. |

The gRPC transport uses plaintext. Supply trusted endpoints on a protected path. Record node release, network byte, genesis, archive floor, tip hash, cumulative work, synchronization and method support for every peer.

| Capability | Methods and checks |
|---|---|
| Peer selection | `GetVersion`, `GetTipInfo` and ascending `ListHeaders` at genesis and tip. Require a synchronized listening peer with healthy checkpoints. |
| Canonical indexing | `GetBlocks`, `GetNetworkDifficulty`, `ListHeaders`. Test at the first requested height and head. Compare response counts, heights, parent links, hashes, algorithm, timestamps and coinbase metadata. Historical genesis has no target query. |
| Reward or proof repair | `ListHeaders` for the indexed hashes. Adjusted-target repair also requires the full historical range methods. Reattribution uses indexed outputs. |
| Live transactions | `SearchKernels`, `SearchUtxos`, `SearchPaymentReferences`, `TransactionState`. A successful tip query alone cannot qualify these. |
| Live mining and mempool | `GetNewBlockTemplate` per algorithm, `GetMempoolStats` and `GetMempoolTransactions`. Record missing permissions independently. |

Prefer two independently operated archival peers. A pruned node may verify headers while lacking old block bodies. Candidate probes run concurrently. The default RPC failover budget is 2s per attempt and 5s overall for a call. A multi-page sync or fork investigation can take longer. Live RPC clients cache peer identity and synchronization checks for up to 15s. Canonical writes use fresh candidate observations and compare the stored genesis. A peer's cumulative work is trusted input. This explorer does not implement Tari consensus or independently validate every proof.

## Upgrade and reconcile

1. Inventory the old interval. Preserve an immutable backup, restore result, binary, configuration, revision, chain tip and sampled discrepancies. Stop the old writers before freezing a final snapshot. Label disputed history and keep it out of routing.
2. Provision a fresh empty database on the intended version. Start a single indexing writer. The server, pollers and indexer normally run embedded migrations at startup. A session advisory lock serializes migration runners. Each migration and its full-name ledger record share a transaction. The two `0003` filenames are separate entries. Migration 0012 converts several bigint columns to numeric, adds indexes and introduces a checkpoint. It can rewrite tables and take exclusive locks.
3. Run `indexer -mode=backfill -from=0`, or use the documented archival floor. CLI `-to=0` means the observed tip. A bounded range ending below that tip stays in syncing state. Each page is committed atomically. After interruption, resume at the next height or replay an overlapping range. A prepend must meet the current interval. Resolve a changed branch with follow before resuming.
4. Run `indexer -mode=audit` against the candidate. The local read-only scan checks schema, boundaries, unique block hashes, links, algorithm, child counts and positions, coinbase presence and basic measurement invariants. It can be expensive. Run after restoration, before cutover and periodically off peak. Alert on nonzero exit. Audit reports inconsistencies and leaves data unchanged.
5. Compare every height and parent with an independent archival source. Compare full child counts, rewards from emission plus fees, raw and adjusted targets and achieved scores. Reconcile searches, pool labels and aggregate totals. Keep a dated manifest of results and all missing historical observations. Neither a consistent local audit nor a current tip proves historical agreement with another node.
6. Start `indexer -mode=follow`, pollers and `server -read-only` on the shadow stack. Confirm readiness, inspection of the declared start height, peer failover, archive coverage, full route behavior, peak load with ingestion and a 24-hour comparison. Require zero unexplained differences and operator approval before traffic changes. Keep old and new writers isolated.

## Repairs

Use the same DSN and archival hosts as the candidate. The commands use the stored genesis. Start with a small interval inside coverage. All four support `-from`, `-to`, `-batch-size` and `-dry-run`. Default range is the entire indexed interval. Default batch sizes are 20 for live repairs and 1,000 for local attribution.

```sh
go run ./cmd/reattribute -from=100 -to=119 -dry-run
go run ./cmd/reindex-rewards -from=100 -to=119 -dry-run
go run ./cmd/backfill-adjusted-difficulty -from=100 -to=119 -dry-run
go run ./cmd/backfill-achieved-difficulty -from=100 -to=119 -dry-run
```

Inspect the differences, snapshot and run the chosen command without `-dry-run` only in the approved target. Each batch compares revision, height, hash and prior values under lock. A changed revision triggers a bounded retry. A later failure leaves earlier committed batches intact. Repeat the preview and require zero changes. Never use single-field repair to resolve a fork or certify unknown legacy provenance.

## Monitor and respond

- `GET /api/health` returns 200 for an answering process and can report a degraded database. `GET /api/ready` returns 200 only with the required schema, matching checkpoint hash, nonempty accumulated work, no quarantine and a verification time within 90s. Read `index.start_height`. Partial history can have a current verified tip. Keep standard polling at 30s or less.
- Scrape `/metrics`. Alert immediately on `explorer_quarantined == 1` or an audit failure. Alert on `explorer_ready == 0` outside bootstrap, a missing scrape, a verification age above two polling periods, or sustained height divergence from an independent peer. Track `explorer_index_height`, `explorer_index_start`, `explorer_index_revision` and `explorer_last_verified_seconds`. Monitor poller activity separately. Missing history stays missing.
- A stale or catching-up index can still serve explicitly labelled historical reads. Remove it from live traffic using readiness. An unresolved fork returns 503 on indexed routes. A merely lagging peer cannot truncate the index. Deep forks and competing heads require a trusted work comparison and a covered common ancestor. Preserve evidence and rebuild a shadow interval if either is missing. Never clear quarantine through a manual row update.
- On database failure, check liveness separately, withdraw routing, restore into an isolated database and repeat the audit and peer comparison. On RPC failure, check synchronization, method access and retention before retry. A successful external pool HTTP response bounds delivery age only. The origin supplies no observation timestamp.
- Set a termination grace period longer than the server's 10s drain budget. Test under actual load. Revert routing to a previously verified stack if available. Otherwise keep the service unavailable while rebuilding. Avoid in-place downgrades. The down SQL can reject values outside signed bigint and does not restore provenance. Preserve both databases and the divergence manifest for investigation.
