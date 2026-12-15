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

MainNet and Esmeralda network bytes pin their standard genesis in the indexer unless you explicitly supply a trusted custom genesis. A known public hash paired with a different byte is invalid. For private chains configure both fields. The public reconciliation profiles require their official genesis. Configure the same identity on all clients, especially before any local checkpoint exists.

Prefer two independently operated archival peers. A pruned node may verify headers while lacking old block bodies. Candidate probes run concurrently. The default RPC failover budget is 2s per attempt and 5s overall for a call. A multi-page sync or fork investigation can take longer. `indexer -batch-size` accepts 1–20 heights. Dense historical pages may need smaller batches or a larger offline read budget. For example, `indexer -mode=backfill -from=1000 -batch-size=10 -archive-timeout=15s` allows 15s for the combined body, target and header reads from one pinned candidate. The archive deadline defaults to 2s and is capped at 30s. Live requests, peer probes and the first pass in follow mode keep the ordinary limits. Live RPC clients cache peer identity and synchronization checks for up to 15s. Canonical writes use fresh candidate observations and compare the stored genesis. A peer's cumulative work is trusted input. This explorer does not implement Tari consensus or independently validate every proof.

When the overlap changes, the follower checks the announced parent's hash first. It walks deeper forks in linked windows of at most 20 headers, stopping at the coverage floor or the configured rollback limit. Header reads can retry on another checked peer with the same head and work. A lagging archive may fill a historical prefix only if a peer on the selected head corroborates it. A matching standby can complete a pruned peer's missing suffix. Only peers on the selected head may supply replacement blocks. Each replacement must include the observed overlap and link to the retained parent. If the replacement ends before the advertised tip, the indexer checks that tip again before publishing. An unresolved fork leaves the old rows in quarantine.

### Recover a slow page while following

The follower first tries eligible peers with the ordinary two-second page budget. A page includes the block bodies, difficulty measurements and headers. If a page hits its local deadline or gRPC reports a page timeout, and no peer can publish a verified result, the follower discards the attempt and retries the sync once. It reads the SQL checkpoint again and checks the peers, work, overlap and replacement from scratch. A responsive standby can therefore serve the first pass without waiting for the longer retry.

The default `-follow-retry-timeout=15s` covers the **whole extra attempt**, including fresh probes and every page of a replacement. It does not limit the first pass. The original probe and live API limits still apply. If a new fork needs quarantine, the retry and its metadata write together have at most 17 seconds at the default setting. A shorter caller deadline or shutdown always wins. A failed quarantine write stops the attempt.

The follower divides the remaining time among sources that can cover the request. A lagging archive counts only if it can finish the range or a peer on the selected head can serve the very next height and the rest of the range. A failed source that returns early leaves more time for later peers. If three eligible sources all stall, the first gets at most five seconds at the default setting. Choose the retry budget using measured page latency and the number of eligible peers.

For follow mode, set `-follow-retry-timeout=0` to disable the second pass or choose a duration above 2s and at most 30s. A longer budget helps with dense blocks but delays the next poll when every peer is slow. If verified pages repeatedly time out, compare response times and coverage across peers, check readiness and try a smaller `-batch-size`. A single dense block can still exceed the deadline. The checkpoint can become stale while the node catches up. Treat repeated timeouts as an availability incident and keep readiness checks enabled.

### Plan an archive backfill

Start with the default sequential reader. To test `-prefetch`, compare the same bounded interval in two empty, isolated databases. Use a single unpruned candidate. Record elapsed time, peak memory, retry counts and the database digest. Give the node time to serve dense pages before increasing parallelism.

```sh
go run ./cmd/indexer -mode=backfill -from=0 -to=999 -batch-size=20 -archive-timeout=15s -prefetch
```

During append, the reader can keep two pages in flight. Each page pins bodies, targets and headers to one peer. Only the ordered consumer validates the incoming edge and publishes. Prepending, repairing covered heights, selecting several eligible peers and reading from a pruned candidate use the sequential path. A fresh probe invalidates queued work. On failure, check the database checkpoint, then retry from the first unpublished height. Choose a smaller batch if the node repeatedly exceeds its deadline. The [reconciliation reader](reconcile.md#run) has separate pacing and timeout controls.

## Upgrade and reconcile

With no checkpoint, the first write and the serving path both require empty `blocks`, `kernels`, `outputs`, `output_spends` and `block_kernels` tables. A partial data-only restore can leave orphan rows even when all constraints look valid again. On refusal, preserve the copy for diagnosis and use a new database or repeat the full restore. Do not delete individual rows to force a bootstrap.

1. Inventory the old interval. Preserve an immutable backup, restore result, binary, configuration, revision, chain tip and sampled discrepancies. Stop the old writers before freezing a final snapshot. Label disputed history and keep it out of routing.
2. For pre-checkpoint history, provision a fresh empty database on the intended version. For a verified 0012, 0013 or 0014 checkpoint, restore a copy and follow the [upgrade procedure](#checkpoint-upgrade-and-rollback) below. Start a single indexing writer. The server, pollers and indexer normally run embedded migrations at startup. A session advisory lock serializes migration runners. Each migration and its full-name ledger record share a transaction. The two `0003` filenames are separate entries. Migration 0012 converts several bigint columns to numeric, adds indexes and introduces a checkpoint. It can rewrite tables and take exclusive locks.
3. Run `indexer -mode=backfill -from=0`, or use the documented archival floor. CLI `-to=0` means the observed tip. A bounded range ending below that tip stays in syncing state. Each page is committed atomically. After interruption, inspect `chain_state`, confirm the genesis and published hash, then resume at the next height or replay an overlapping range. If the tip moved during a full backfill, catch up to a verified head before requesting `reconcile -full`. Freeze all writers before comparison. A prepend must meet the current interval. Resolve a changed branch with follow before resuming.
4. Run `indexer -mode=audit` against the candidate. The local read-only scan checks schema, boundaries, unique block hashes, links, algorithm, child counts and positions, coinbase presence and basic measurement invariants. It can be expensive. Run after restoration, before cutover and periodically off peak. Alert on nonzero exit. Audit reports inconsistencies and leaves data unchanged.
5. Run the [read-only comparison](reconcile.md) for every height and parent against an independent archival source. Compare full child counts, rewards from emission plus fees, raw and adjusted targets and achieved scores. Reconcile searches, pool labels and aggregate totals. Keep a dated manifest of results and all missing historical observations. Neither a consistent local audit nor a current tip proves historical agreement with another node.
6. Start `indexer -mode=follow`, pollers and `server -read-only` on the shadow stack. Confirm readiness, inspection of the declared start height, peer failover, archive coverage, full route behavior, peak load with ingestion and a 24-hour comparison. Require zero unexplained differences and operator approval before traffic changes. Keep old and new writers isolated.

A [second header witness](witness.md) can corroborate a body archive when only pruned data remains elsewhere. A diagnostic run against the indexing source keeps `qualified=false`. Supply independently sourced bodies before treating the full history as verified. For a partial index record the coverage floor and any missing prehistory.

### Checkpoint upgrade and rollback

Migration `0013_pending_tip` adds `pending_height`, `pending_hash` and `pending_work` with a check constraint on the single checkpoint row. These identify the peer head observed while an earlier SQL page was published. They prevent accepting a lower-work branch after a restart. The advertised head can be far ahead of the database. Only a verified **local** head carries `accumulated_work` and `verified_at`. A previously incomplete 0012 checkpoint starts without a trusted work bound. A matching continuation can establish one, but a height advantage alone cannot authorize deleting its existing suffix.

Migration `0014_payment_index` adds the input count to each block and appends the output hash, payment reference and minimum value promise to each output. The `output_spends` table follows the consuming block so rolling back a suffix removes even spends of very old outputs. Existing blocks have a NULL input count. A zero count means the body was checked and had no spends. The migration builds indexes and validates constraints on existing tables under lock. Time it on the restored copy, including the [extra storage](retention.md#payment-storage), WAL and backup space. Drain all older processes before the migration. A previous writer cannot maintain these columns.

Migration `0015_explicit_checkpoint` removes the default on the checkpoint's `singleton` key. Current publishers supply it explicitly. An older indexer can replace outputs without their payment references while leaving every block marked covered. Its implicit checkpoint insert now fails with SQLSTATE `23502` and PostgreSQL rolls back the entire transaction, including the replaced children. A current reader rejects a restored default. This guard covers checkpoint publication. Older readers, pollers, repair commands and direct updates can still run in some combinations. Isolate the upgraded database from all previous processes and their database roles.

1. Drain the old server, indexer, repair commands and pollers. Back up the database and migration ledger, restore to an isolated copy and confirm that only the intended network is present. Keep the original binaries and database together for rollback. Mixed writer versions can lose fork-choice information.
2. Start one upgraded writer against the copy. Verify the ledger and checkpoint below. Inspect a stopped or read-only snapshot again after catch-up. A pending head requires an empty local work field and a null verification time. Require nonempty local work and a verification timestamp for a complete peer comparison. A zero pending height, empty pending hash and empty pending work mean no pending head.
3. Refresh [payment coverage](#payment-coverage) from archive bodies. Before returning readers, run the audit, peer comparison and acceptance steps above. Diagnose a failed comparison from the frozen evidence. Do not edit work or quarantine fields by hand.

```sql
SELECT version FROM schema_migrations
WHERE version IN ('0013_pending_tip', '0014_payment_index', '0015_explicit_checkpoint') ORDER BY version;
-- Require one row with is_nullable = 'NO' and no default.
SELECT is_nullable, column_default FROM information_schema.columns
WHERE table_schema = current_schema() AND table_name = 'chain_state' AND column_name = 'singleton';
SELECT start_height, tip_height, tip_hash, genesis_hash, revision, verified_at,
       accumulated_work, pending_height, pending_hash, pending_work,
       quarantine_reason <> '' AS quarantined
FROM chain_state WHERE singleton;
```

For rollback, withdraw the candidate and route to a previously verified stack if it still meets its own readiness checks. After any payment rows have been indexed, restore the matched backup and binaries. To undo **0015 and an unused 0014 together** on a stopped isolated copy with no later migration, run the following from the repository root with `psql`. The whole transaction must abort if it would discard indexed payment data. Keep the checkpoint guard in place on populated candidates. If an old indexer fails on the singleton key, stop it and run the current audit. If earlier mixed writes reached the database before the guard was installed, check the child rows against archive bodies and refresh affected heights. Coverage counters alone can miss lost references. Confirm that the 0013 binary can audit the copy before returning it to service.

```sql
\set ON_ERROR_STOP on
BEGIN;
\i internal/db/migrations/0015_explicit_checkpoint.down.sql
DELETE FROM schema_migrations WHERE version = '0015_explicit_checkpoint';
\i internal/db/migrations/0014_payment_index.down.sql
DELETE FROM schema_migrations WHERE version = '0014_payment_index';
COMMIT;
```

The following manual rollback applies **only to 0013 on an isolated copy** with all processes stopped, no newer migrations, no pending head and a verified covered checkpoint. It must abort if catch-up is in progress. Run from the repository root in `psql`. Afterward, use the matching 0012 binary and repeat the audit and independent comparison. Starting a newer writer applies its embedded migrations again.

```sql
\set ON_ERROR_STOP on
BEGIN;
\i internal/db/migrations/0013_pending_tip.down.sql
DELETE FROM schema_migrations WHERE version = '0013_pending_tip';
COMMIT;
```

### Payment coverage

Use a separate candidate and an unpruned node. A migration cannot reconstruct spends from commitments. For a complete rebuild use an empty database with `indexer -mode=backfill -from=0` through the tip. To refresh an existing verified checkpoint from genesis, run the same command with all other writers stopped. On a partial index use the declared first height to retain that floor. Check the indexed hashes before resuming an interrupted refresh. A continuation at `tip_height+1` only indexes new blocks. For existing gaps, resume at the earliest uncovered height.

```sql
SELECT count(*) AS blocks, count(payment_input_count) AS covered,
       min(height) FILTER (WHERE payment_input_count IS NULL) AS first_gap,
       max(height) FILTER (WHERE payment_input_count IS NULL) AS last_gap,
       sum(payment_input_count) AS expected_spends
FROM blocks;
SELECT count(*) AS outputs, count(payment_reference) AS references FROM outputs;
SELECT count(*) AS spends FROM output_spends;
```

For complete public-network coverage require a nonempty verified interval, no gaps, one reference per output, a matching spend count and a clean audit. Then compare the projection to [archive data](reconcile.md) for every height. The audit checks structure. It cannot validate the historical contents of individual rows against an archive.

A search response can include `payment_index_start`. This decimal string is the first height of the uninterrupted indexed payment interval ending at `X-Index-Height`. A missing field means no such interval exists. Isolated older creations or spends can still be found. Compare the start with `X-Index-Start` before interpreting a miss.

- `spent` requires positive evidence. Check the consuming block as well as the creation. An input can spend an output in the same block.
- `burned` indicates an indexed burn output. The output never enters the unspent set.
- `not_observed` means there is no matching indexed spend. It gives no assurance that the output can be spent. Index hits take precedence over live fallbacks.
- `unspent` comes from a live node reporting an unspent payment. Check the observation time and any branch conflict. The optional `is_spent` boolean is omitted for `burned` and `not_observed`.

## Repairs

Use the same DSN and archival hosts as the candidate. The commands use the stored genesis. Start with a small interval inside coverage. All four support `-from`, `-to`, `-batch-size` and `-dry-run`. Default range is the entire indexed interval. Default batch sizes are 20 for live repairs and 1,000 for local attribution.

```sh
go run ./cmd/reattribute -from=100 -to=119 -dry-run
go run ./cmd/reindex-rewards -from=100 -to=119 -dry-run
go run ./cmd/backfill-adjusted-difficulty -from=100 -to=119 -dry-run
go run ./cmd/backfill-achieved-difficulty -from=100 -to=119 -dry-run
```

For adjusted difficulty, a SQL batch of up to 1,000 heights is read in connected pages of at most 20 bodies. All pages in one attempt use one pinned peer. A failed page discards the whole attempt. If a dense interval exceeds the two-second default, try `-archive-timeout=15s` on this command. The maximum is 30 seconds per page. Reduce `-batch-size` to shorten each batch and reduce conflicts with publication. The header-only commands keep the standard RPC limits.

A preview works on a read-only connection. Each batch rechecks its checkpoint and rows in one repeatable-read snapshot after any RPCs. A later writer can invalidate that preview. Inspect the differences, snapshot and run the chosen command without `-dry-run` only in the approved target. Apply compares revision, height, hash and prior values again under lock. A changed revision triggers a bounded retry. A later failure leaves earlier committed batches intact. Repeat the preview and require zero changes. Never use single-field repair to resolve a fork or certify unknown legacy provenance.

## Live and indexed observations

The homepage, tip, search, transaction state, live mempool and aggregate history page and JSON requests share a per-client budget of one request per second with a burst of five. Handle `429` before retrying. Keep RPC deadlines distinct from observation timestamps. The index reader releases its database connection during live search and checks the latest local branch again before linking a result.

- A lookup can return a local match without a node. Check `indexed_only`, `partial` and the declared interval. A 32-byte query can be a signature scalar, commitment or payment reference. Multiple matches need a more specific identifier. A 64-byte query supplies both nonce and signature. A live UTXO lookup can miss spent outputs. A payment reference must match the creation block and output hash. Isolated spend evidence cannot establish that match. An empty stream cannot prove global absence. An archive can return `PermissionDenied` for payment references even when historical reads work. Test each configured peer with a known reference. A failed method with no usable match yields an incomplete lookup, while a valid match from a different method can carry `partial=true`.
- When the peer reports another hash at a covered height, `block_conflict` or `payment_reference.spent_block_conflict` identifies the conflict and suppresses that link. A matching indexed hash with contradictory child evidence, timestamp or commitment returns 503. Out-of-coverage results can still appear without local links.
- `/api/tx-state` returns the node’s transaction state. Query that endpoint separately for pending transactions. A lookup failure returns a service error. A node can return `UNKNOWN` on a successful call.
- The homepage gives the live mempool aggregate 150 ms. A slow archive can answer the detail request but miss this deadline, especially during peer verification. After a failed live call the homepage allows 30 ms to read one poller sample. It shows the live warning and a UTC timestamp with the recorded counts only if the newest row is valid, at most 90 seconds old and not in the future. A recorded zero is meaningful. Disabled live reads, missing samples and older data leave the panel without counts. This aggregate belongs to the poller's observation time and can come from a different node. No recorded sample substitutes for pending transactions or a live API response.
- `/api/mempool` can return one observation with `partial=true` if the other failed. A list and a counter can disagree when observed at different times. `/api/mempool/history` reports only the stored aggregate samples. A failed read or an observation that exceeds the database range leaves a gap. Counts must fit a nonnegative signed 32-bit integer and weight a nonnegative signed 64-bit integer. A stored negative value makes the history request unavailable and the metrics query reports failure. Avoid filling gaps with zeroes.
- The external pool reports activity, network and a single recent block page. Configure the pool for the intended chain. Pool event time, block time and report delivery time are different clocks. An expired network report is unavailable, even if activity or recent blocks are fresh. No pool report updates the local index.

## Monitor and respond

- `GET /api/health` returns 200 for an answering process and can report a degraded database. `GET /api/ready` returns 200 only with the required schema, matching checkpoint hash, nonempty accumulated work, no quarantine and a verification time within 90s. Read `index.start_height`. Partial history can have a current verified tip. Keep standard polling at 30s or less.
- A ready response checks the schema and published boundaries, including outlying child rows. It does not scan every interior row. List and detail reads check returned heights, adjacent links and child positions. Indexed search checks the block behind a hit. Summaries and charts check the header range they read. A defect inside such a range can produce HTTP 503 and `X-Index-Status: unavailable` while a disjoint range remains readable. Withdraw a suspect restore and run the complete audit and comparison.
- Scrape `/metrics`. Load the [Prometheus alerts](monitoring.md) and test missing, stale and recovering targets before enabling routing. Alert immediately on `explorer_quarantined == 1` or an audit failure. Alert on `explorer_ready == 0` outside bootstrap, a missing scrape, a verification age above two polling periods, or sustained height divergence from an independent peer. Track `explorer_index_height`, `explorer_index_start`, `explorer_index_revision` and `explorer_last_verified_seconds`. Monitor poller activity separately. Missing history stays missing.
- A stale or catching-up index can still serve explicitly labelled historical reads. Remove it from live traffic using readiness. An unresolved fork returns 503 on indexed routes. A merely lagging peer cannot truncate the index. Deep forks and competing heads require a trusted work comparison and a covered common ancestor. Preserve evidence and rebuild a shadow interval if either is missing. Never clear quarantine through a manual row update.
- On database failure, check liveness separately, withdraw routing, restore into an isolated database and repeat the audit and peer comparison. On RPC failure, check synchronization, method access and retention before retry. A successful external pool HTTP response bounds delivery age only. The origin supplies no observation timestamp.
- Measure table and index growth with [the storage report](retention.md). Retention is disabled unless an operator runs it. Preserve backups and verify the oldest supported query before deleting samples.
- Set a termination grace period longer than the server's 10s drain budget. Test under actual load. Revert routing to a previously verified stack if available. Otherwise keep the service unavailable while rebuilding. Avoid in-place downgrades. The down SQL can reject values outside signed bigint and does not restore provenance. Preserve both databases and the divergence manifest for investigation.
