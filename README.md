# go-tari-explorer

A Tari base-layer explorer for MainNet, Esmeralda and LocalNet. A Go indexer follows a base node into PostgreSQL. A separate HTTP service serves HTML, PNG and JSON. Three optional pollers record observations that cannot all be recovered from the chain.

**Upgrading an existing deployment** — keep the old database intact. Migration 0012 quarantines pre-checkpoint rows. Rebuild those into a fresh database and reconcile against a separate archival source before switching traffic. Migration 0013 preserves the head observed during catch-up. Migration 0014 adds payment creation and spend indexes. Existing rows start with unknown payment coverage. Migration 0015 rejects checkpoint writes from older indexers. Drain older processes and refresh from archival block bodies on a separate candidate before relying on historical search. Follow the [upgrade and rollback procedure](docs/operations.md#upgrade-and-reconcile).

## Start a fresh instance

Use Go 1.25 or newer, PostgreSQL 18 or 19 and a trusted Tari gRPC service. Create a separate empty database per network. Supply `TARI_EXPLORER_POSTGRES_DSN` via the process environment. Local defaults are for development. Each binary accepts `-help`.

```sh
export TARI_EXPLORER_NODE_HOSTS='archive-a.example:18142,archive-b.example:18142'
export TARI_EXPLORER_NETWORK=0
export TARI_EXPLORER_HTTP_ADDR=127.0.0.1:8080
go build ./...
go run ./cmd/indexer -mode=backfill -from=0
go run ./cmd/indexer -mode=audit
go run ./cmd/indexer -mode=follow
```

Replace the example hosts. For a cutover, pause before starting follow mode and complete the [frozen archive comparison](docs/reconcile.md). For an intentional partial index, set `-from` to the first retained height and document that boundary. Backfill stops at a fixed tip. On a single unpruned archive, optional `-prefetch` can read the next page while appending. Run a bounded trial before enabling it for a long import. Follow catches up and checks the current head every 30 seconds. Run the server in a separate process with the same configuration.

```sh
go run ./cmd/server -read-only
```

Open [blocks](http://127.0.0.1:8080/), [analysis](http://127.0.0.1:8080/analysis) or the [API reference](http://127.0.0.1:8080/api/docs). `-read-only` checks the schema and skips migrations. `-index-only` disables node and external pool calls, including live search. Indexed kernel and output search still work.

## Commands

| Command under `cmd/` | Purpose |
|---|---|
| `indexer` | Backfill, follow or audit a checkpoint. Follow defaults to a maximum automatic rollback of 100 blocks. |
| `reconcile` | Compare a frozen database with one explicit body archive, optionally adding a second [header witness](docs/witness.md). Produces a JSON Lines manifest without writing to either source. |
| `retention` | [Preview or prune](docs/retention.md) one batch of old mempool or template observations. Keep all history by default. |
| `server` | Render block lists, details, search, transaction state, pool statistics, analysis, mempool and API routes. |
| `template-difficulty-poller` | Refresh next-block targets per algorithm every second. Display requires the indexed parent and a sample within 15 seconds. |
| `difficulty-poller` | Persist changed last-mined targets from the index every second. The homepage reads the latest canonical blocks directly. |
| `mempool-poller` | Sample unconfirmed count, reorg count and weight every 30 seconds. |
| `algobuckets` | Emit a local block-count report by height and algorithm. Check the interval first. |
| `reattribute`, `reindex-rewards`, `backfill-adjusted-difficulty`, `backfill-achieved-difficulty` | Preview or apply a field-specific repair over already indexed heights. See [repair procedure](docs/operations.md#repairs). |
| `devseed`, `devfakenode` | Development fixtures for individual pages. Keep separate from canonical databases. |

## Data contract

- One database tracks one genesis and a contiguous inclusive interval. The header, indexed kernels, outputs, orphan invalidation and checkpoint commit together. Block and report reads share a repeatable-read snapshot. The checkpoint revision can advance even when the tip height is unchanged. Intermediate pages retain the selected peer’s work separately and keep readiness at HTTP 503 until the indexed head is verified.
- The raw target comes from `GetNetworkDifficulty`. Its optional adjusted target includes backoff. The achieved difficulty is the header proof score. Next-template targets are forward-looking. Genesis has no historical target. Blank or unavailable observations stay distinct from measured values.
- Rewards use the header amount in integer MicroMinotari, including fees. One XTM is 1,000,000 MicroMinotari. A zero reward is the compatibility sentinel for an unknown amount. Check `reward_known` and aggregate unknown counts before using totals. Amounts and targets with an `_exact` suffix are decimal strings for lossless JavaScript conversion.
- Pool attribution uses all coinbase outputs. Missing, conflicting or invalid labels can yield an unattributed block. The original bytes are retained in outputs. `instance_suffix` shows up to eight bytes after the first NUL in hex. It never contributes to pool identity. Recognized aliases are grouped consistently. Miner tags are self-reported.
- `/search` accepts 64 hex characters for a kernel scalar, output commitment or payment reference, or 128 for a full nonce and signature. Live links require matching indexed block evidence. Check `block_conflict` and `payment_reference.spent_block_conflict` for forks at an indexed height. An uncovered height has no local link. `/tx-state` takes the full signature. A failure to query a source is presented separately from a miss. For JSON use `/api/search?q=…` and `/api/tx-state?excess_sig=…`. `payment_index_start` gives the beginning of continuous payment coverage through the indexed tip when available. `spend_status=not_observed` leaves spendability unknown. A search miss cannot rule out a pending transaction. See [lookup evidence](docs/operations.md#payment-coverage).
- Specify each numeric cursor or limit once. Older block pages (`/?before=HEIGHT`) open a fresh index snapshot with its coverage and no live mempool panel. When paging through `/api/blocks`, check the returned `X-Index-Hash` and compare the previous page’s last `prev_hash` with the next page’s first `hash`. Restart if the rows no longer link. A growing tip alone can change the index hash.
- `/pool-stats` combines three external reports. `/api/pool-stats` returns activity, `/api/pool-network` the pool’s reported network tip, and `/api/pool-blocks?limit=25` up to 25 recent pool claims. Pool event times can differ from header timestamps. Hashes, status and amounts in those reports are separate from the local index.
- `/analysis/{report}`, `/analysis/{report}.png` and `/api/analysis/{report}` share inclusive `from`, `to` and `bucket_size`. Explicit `to=0` selects genesis. The range is limited to 500,000 heights and 1,000 aligned buckets. Difficulty has four independent panels. The HTML page embeds the image produced from the same observations as its table.
- Mempool history uses UTC RFC3339 timestamps with up to six fractional digits. The default window is 15 minutes. The maximum is 24 hours and 1,000 observations. `/api/mempool/history` reads stored aggregates. `/api/mempool` observes statistics and transactions through separate RPCs. Check `partial`, component timestamps and errors before treating an empty list as a measurement. A list exceeding 1,000 transactions or 16 MiB is reported unavailable.
- [OpenAPI](docs/openapi.yaml) is available as `/api/spec` or `/api/spec?format=json`. See `/api/health` for liveness, `/api/ready` for recent index verification and `/metrics` for operational gauges.

## Verification

Use disposable test databases only. Integration suites truncate tables. The [CI workflow](.github/workflows/ci.yml) creates isolated databases, lists the test DSN variables and fails on skipped tests. Packages sharing a database run serially.

```sh
go mod tidy -diff
go build ./...
go vet ./...
gofmt -l .
go test -race -p 1 -count=1 ./...
```

Run the [Prometheus rule tests](docs/monitoring.md#prometheus-setup) when changing metrics or alerts. A local run without the test DSNs can skip integration coverage. Inspect the test events before accepting a result. See [contribution guidance](CONTRIBUTING.md).

## License

MIT — see [LICENSE](LICENSE).
