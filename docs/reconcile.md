# Reconciling a frozen Tari explorer database

Use `cmd/reconcile` after [the local audit](operations.md#upgrade-and-reconcile) and before switching traffic. It compares PostgreSQL with a single, explicitly named Tari archive over gRPC. An optional [header witness](witness.md) can corroborate headers and targets. The command performs SELECTs only, skips migrations and never repairs data. A successful check applies to the frozen checkpoint and the requested interval. It says nothing about later blocks, current readiness or transaction lifecycle behavior.

## Prepare the comparison

1. Preserve the original backup. Restore or freeze the shadow database. Stop its writers, including follow mode, which advances the checkpoint revision even when the height stays the same. Block manual SQL changes. The command checks each batch in a short read-only transaction and rejects checkpoint changes. It then recomputes the complete database digest under one repeatable-read snapshot. Budget for a second local scan of the selected interval. No archive RPC runs inside that transaction.
2. Give the process a SELECT-only `TARI_EXPLORER_POSTGRES_DSN` via its environment. Set `TARI_EXPLORER_NODE_HOSTS` to the actual comma-separated indexing sources for the overlap check. Optionally set `TARI_EXPLORER_GENESIS_HASH` to a trusted 64-character hex genesis hash. The CLI requires its own explicit `-archive host:port` and `-network` arguments. It never dials the indexing list or falls back to a default DSN.
3. Verify the archive's operator, provenance, network, sync and retention independently. Supply a protected transport path for plaintext gRPC. The node must expose `GetVersion`, `GetTipInfo`, ascending `ListHeaders`, `GetBlocks` and `GetNetworkDifficulty`. Use a single stable endpoint without backend rotation. Save the endpoint, node release, explorer commit, database snapshot identifier, command options and UTC time with the result. Keep credentials out of the record.
4. Use `-independent` only after verifying independent operation. This mode refuses a normalized host and port also present in the indexing list. DNS aliases, proxies, shared storage and common upstreams cannot be detected from an endpoint string. For testing against the indexing source or a peer of unknown provenance, choose `-allow-same-source`. Such a run always reports `qualified=false`.

Use schema 0015 for this version of the command. Since migration 0013, a database can hold a peer head observed during catch-up. The `start` record includes this as `pending_head` or null, separate from the indexed `checkpoint`. A peer must meet the stored cumulative-work bound. Equal work requires the same head. An older verified header chain alone cannot authorize a competing branch. A bounded diagnostic can run while a stopped index is incomplete, provided the requested interval is present. Finish catch-up before `-full`. Review [checkpoint upgrade and rollback](operations.md#checkpoint-upgrade-and-rollback) before changing versions.

## Run

Build once from the repository root. The examples use placeholder hostnames. Set the DSN through the environment before starting.

```sh
go build -o ./reconcile ./cmd/reconcile
export TARI_EXPLORER_NODE_HOSTS='index-a.example:18142,index-b.example:18142'
./reconcile -network 0 -archive archive-c.example:18142 -independent \
  -from 407918 -to 407937 > mainnet-sample.jsonl
./reconcile -network 0 -archive archive-c.example:18142 -independent -batch-interval 250ms \
  -full > mainnet-full.jsonl
```

For a bounded diagnostic on a separate Esmeralda database, supply that network's DSN and indexing sources, then run

```sh
./reconcile -network 38 -archive index-test.example:18141 -allow-same-source \
  -from 1108403 -to 1108422 > esmeralda-diagnostic.jsonl
```

- `-full` covers height zero through the database checkpoint, inclusive. It requires an unquarantined genesis-based index with accumulated work and verification time, plus a peer retaining all requested bodies. The archive can advance while the command runs. Its initial head, the checkpoint and the requested end hash must still be on the same chain at completion. Check `lag_at_start` before interpreting the result.
- Supply both `-from` and `-to` for a bounded comparison. `-to 0` means genesis. Both boundaries must lie within indexed coverage. Partial or still-syncing checkpoints can be inspected this way. The command checks adjacent headers and requires the archive to cover the database checkpoint even for historical comparisons.
- `-batch-size` accepts 1 through 20 and defaults to 20. Set `-batch-interval` to a nonnegative duration to pace archive requests. The default is zero. For example, 50,000 batches with a 250ms interval add about 3h28m to a scan. The delay falls between completed batches, outside database transactions. It does not apply to the final database-only scan.
- The default fetches one page at a time. `-prefetch` allows two adjacent pages in flight and requires a zero `-batch-interval`. Each page still reads bodies, targets and headers in that order on the same pinned archive. Genesis has no target request. The verifier compares pages in height order and opens only one short database transaction per batch. It never waits for a prefetched page inside that transaction.
- Prefetch can help when network latency dominates. Budget for up to two decoded pages per peer, or 40 archive blocks at the maximum batch size, plus database rows and comparison buffers. This also increases concurrent load on the archive and any witness. Try a bounded interval first. Compare elapsed time, retries, peak memory and final digests with the default mode, especially on dense history.
- The default overall `-timeout` is 24h, including pacing, retries and the database replay. The `-archive-timeout` deadline covers a single pinned page of bodies, targets and headers. It defaults to 2s and has a maximum of 30s. For dense historical pages, test `-archive-timeout 15s` on a small interval. Peer probes and header witness calls keep their standard budgets. Deadlines and gRPC unavailability allow up to two retries of an entire archive read at the same endpoint after 250ms and 500ms. Partial attempts never contribute to totals. Incomplete streams, invalid data and database errors stop the run. If a busy peer repeatedly times out on a dense range, reduce the batch size and start a new run. Output from interrupted runs cannot be concatenated into a qualifying manifest.
- `-allow-unsynced-localnet` is available only for peerless network 16 fixtures. LocalNet comparisons always remain diagnostic.

### Recovering dense archive pages

By default a third timeout ends the run. To keep a large batch size for ordinary history and retry smaller ranges only where needed, first try the following on a dense interval.

```sh
./reconcile -network 0 -archive archive-c.example:18142 -independent \
  -archive-timeout 15s -split-on-timeout -from 0 -to 99 > mainnet-dense.jsonl
```

With `-split-on-timeout`, the original request and both retries must all fail exclusively with deadlines, while the overall command deadline remains live. A gRPC unavailable response still permits the usual retries but disqualifies that range from splitting. A validation failure stops immediately, even if the same error also reports a deadline.

The verifier retries the two halves sequentially on the same archive. Each half gets its own normal body, target and header checks, timeout and retry budget. A half may split once more. Single heights never split. A configured pacing interval applies between halves. The archive must also supply the original range's complete headers before recovery, then all targets above genesis and the complete headers again after recovery. These extra reads use the standard two-second RPC budget. The verifier checks parent links across every cut, stable headers, achieved scores, rewards, kernel counts, target pairs and ordered coinbase extras. Confirmation depth and hashrate estimates can vary. No partial recovery enters the comparison.

Two levels allow up to seven ranges per original page, or 21 verified range attempts plus up to nine extra header and target calls including retries. The overall deadline still applies. Splitting can increase load and elapsed time. Prefer a smaller `-batch-size` if many pages time out. Combining this option with `-prefetch` keeps the limit of two logical pages in flight. A [header witness](witness.md) must still serve the entire original range.

## Interpret the JSON Lines manifest

A process exit of 0 means all requested rows matched. Exit 1 signals a difference, error, changed checkpoint, unavailable history or interrupted comparison. Exit 2 signals invalid invocation. Capture the process status as well as stdout. A missing final summary, truncated file or writer error invalidates a run.

| Record | Contents |
|---|---|
| `start` | Format `tari-reconcile-v1`, requested scope, `prefetch`, `split_on_timeout`, `max_split_depth`, pacing interval, archive timeout, retry limit, source declarations, UTC time, endpoint fingerprint, archive metadata and the database checkpoint. The fingerprint is SHA-256 of the normalized host and decimal port. |
| `difference` | A differing height, sorted field paths or `missing_block`, and SHA-256 fingerprints of the two projections. Raw child data and coinbase bytes stay out of the manifest. |
| `batch` | Original inclusive range, last archive hash, `retries`, `archive_splits`, number of different heights and running SHA-256 digests. |
| `end` | Final archive observation and unchanged database revision after all checks. |
| `summary` | Completion, match and qualification flags, UTC finish, pacing interval, archive retries including probes and boundary reads, differences, exact decimal fee and reward totals, row counts, per-algorithm counts, attribution and measurement counts, independent checks and final digests. Early failures may produce only a failure summary. |

Each `archive_splits` increment represents one decision to bisect a range. A page can have up to three. The summary includes the total, including recovery attempts that failed. Retry counts include repeats of any archive read, including subranges and verification reads, on completed pages and the page that failed. The first attempt for a new range is a separate read. If a previous page fails, the verifier cancels and waits for any pending work. It discards later pages, including their split and retry counts, even if they had already finished.

Digests cover one compact Go JSON encoding of `db.IndexedBlock` per height in ascending order, with kernels, outputs, payment creations and spent output hashes ordered by their respective wire positions. A missing payment projection encodes as null. The stored minimum value promise is part of each creation. A manifest from before payment indexing has a different digest format. Empty proof data and coinbase extras encode as zero-length byte strings. Missing blocks use JSON `null`. Per-height fingerprints exclude the line feed. Running and final digests include one LF after every height and are independent of batch size. Compare digests using the same code revision. Preserve original JSON bytes when archiving evidence.

Require process success, the intended checkpoint and network, contiguous batches through the requested end, `complete=true`, `matched=true`, zero differing heights and matching final digests. For independent full-history evidence also require `qualified=true`. This flag additionally requires `-full`, an independent declaration, MainNet or Esmeralda, coverage beyond genesis, a reconstructed raw target at every non-genesis height, verified checkpoint work and matching kernel, input and block-output roots at every height. A bounded match or a same-source diagnostic never qualifies. Review each discrepancy against raw source data, then rebuild or use a [guarded repair](operations.md#repairs) on a separate writable candidate. Rerun the comparison from a fresh frozen checkpoint. Never infer deployment approval from this manifest.

For a MainNet or Esmeralda scan from genesis through a verified checkpoint, require `verified_checkpoint_work` in the summary. It is a big-endian hexadecimal integer. Leading zero bytes in the recorded checkpoint are immaterial. Shorter prefixes, pending heads and suffix comparisons cannot verify the frozen total and omit the field.

The [work calculation](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/blocks/accumulated_data.rs) adds each predicted raw target to a separate sum starting at one per algorithm. Multiply the RXM, SHA3X and RXT sums. Include the entire C29 sum from MainNet height 126,000 or Esmeralda height 181,000, including C29 blocks before that transition. Adjusted targets and achieved scores never enter this product.

Check the summary field `raw_target_verification` alongside `recomputed.raw_lwma_targets`. The latter counts non-genesis target pairs replayed and checked against the archive before any failure. A database discrepancy still produces a `difference` record. A conflicting archive prediction stops the comparison with a height-specific error, even if PostgreSQL and the archive agree.

| Mode | Evidence |
|---|---|
| `independent_lwma` | MainNet or Esmeralda starting at height zero. On success the replay count equals the requested end height. This describes the calculation and does not certify the archive operator's independence. |
| `archive_only_missing_genesis` | A public interval starting above zero. The verifier checks archive raw targets against consensus bounds and PostgreSQL. It can derive adjusted targets from those observations, but cannot reconstruct the raw targets without earlier history. |
| `localnet_constant` | LocalNet clamps both targets to one. No public-network replay. |
| `genesis_only` | No target at height zero. |
| `not_started` | Comparison failed before target verification began. |

## What is verified

The command compares every stored header field, parent, timestamp, algorithm, raw and adjusted targets, achieved difficulty, kernel and output counts, every indexed child field and position, coinbase-derived pool label and reward. It reuses the explorer's pool parsing policy on archive bytes. Labels are self-reported. It checks the searchable signature and commitment columns directly. It compares the payment reference derived from each block and output hash, each creation's minimum value promise and each consuming input's reconstructed spent output hash. Refresh [legacy rows](operations.md#payment-coverage) before comparison. It does not test HTTP routing or live pending transactions.

The wire contract is Tari v6. The pinned reference is [v6.3.0](https://github.com/tari-project/tari/tree/c0055e8d9666baf89da380e95a93dc9a852e0b38). MainNet and Esmeralda also require the [network-specific genesis hashes](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/blocks/genesis_block.rs). The command applies the following [historical header schedules](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/transaction_components/src/consensus/consensus_constants.rs).

| Network | Header versions | Active algorithms |
|---|---|---|
| MainNet 0 | V0 through 14,999, V1 from 15,000, V2 from 95,000 | RXM and SHA3X initially, RXT from 15,000, C29 from 95,000 |
| Esmeralda 38 | V0 through 81,999, V2 from 82,000 | RXM and SHA3X initially, RXT from 52,000, C29 from 82,000 |
| LocalNet 16 | V0 | All four |

At height zero the verifier requires exactly 253 inputs, 674 outputs and 254 kernels on MainNet, or 313 inputs, 794 outputs and 314 kernels on Esmeralda. Each body's kernel count must equal the increase in cumulative kernel MMR leaves. A bounded comparison checks the preceding header hash before using its MMR size. The output SMT records unspent state and cannot serve as a count of the block's outputs. The command also checks for stored children outside indexed coverage.

On MainNet and Esmeralda the verifier uses the archive's full wire data to recompute [kernel, input and output hashes](https://github.com/tari-project/tari/tree/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/transaction_components/src/transaction_components) before relying on the projected rows. It supports full V0 bodies with standard, coinbase and burn outputs. A compact input, an unknown encoding or a changed digest stops comparison. Each supplied payment reference must bind its output hash and creating block hash.

Check `summary.body_checks` against the archive totals and the requested range.

- `kernel_hashes` and `output_hashes` must equal `archive.kernels` and `archive.outputs`. Require `archive.payment_blocks` equal to `archive.blocks`, `archive.payment_references` equal to `archive.outputs`, and `archive.spent_outputs` equal to `body_checks.input_hashes`. The corresponding `index` totals must agree. `body_checks.payment_references` counts only references explicitly supplied by the node. When a wire reference is omitted, the verifier derives the indexed reference from the two hashes.
- `input_and_block_output_root_pairs` must equal `archive.blocks`. Each input tree starts empty. The block output tree contains coinbase leaves and one final root for all other outputs, [including the empty case](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/chain_storage/blockchain_database.rs#L3050-L3078).
- `cumulative_kernel_roots` must equal `archive.blocks` on scans starting at zero. Later starts check each kernel hash and the leaf-count delta but cannot reconstruct prior peaks. LocalNet diagnostics skip these public-network body checks and report zero counts.

The three roots bind these records to each checked header. A header witness still cannot provide a second copy of all bodies. The block output root covers a single block. It is distinct from the global unspent-output tree.

Synchronize the database and verifier clocks. A verification time in the future or before public genesis invalidates a checkpoint. The verifier checks the [540-second future time limit](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/transaction_components/src/consensus/consensus_constants.rs) against checkpoint verification time. It uses the current time for bounded checks during an unfinished import. Old frozen checkpoints are permitted.

The verifier recomputes [network-separated header hashes](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/node_components/src/blocks/block_header.rs), SHA3X scores, C29 graph cycles and packed-edge digest scores and [integer emission](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/transaction_components/src/consensus/emission.rs) plus kernel fees. The emission cursor includes the network premine and epoch-based tail. Genesis has no target and no subsidy. Later heights require explicit adjusted targets even in historical periods without exponential backoff.

For MainNet and Esmeralda, both `-full` and `-from 0` independently replay the [linearly weighted moving average (LWMA)](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/proof_of_work/lwma_diff.rs) from the linked headers' heights, timestamps and algorithm IDs. Neither PostgreSQL nor the node supplies a target to the calculation. The verifier keeps at most 91 [same-algorithm samples](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/chain_storage/blockchain_database.rs#L3798-L3839) per algorithm across batches. Genesis opens the first SHA3X interval. The oldest sample supplies only a timestamp. Each later sample contributes its computed base target and a solve time normalized by the effective adjustment in force at that block. The verifier uses integer arithmetic, handles out-of-order timestamps within each window and clamps the result to the active algorithm's bounds.

| Network | Target seconds per algorithm | Prior gaps used |
|---|---|---|
| MainNet | 240 initially, 360 from 15,000, 480 from 95,000 | Up to 90 initially, 45 from 350,000 |
| Esmeralda | 60 | Up to 90 initially, 45 from 860,000 |

The verifier [derives the adjusted target](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/proof_of_work/pow_backoff.rs) from the base and the number of consecutive preceding blocks with the same algorithm. The multiplier doubles per preceding block, up to the active cap. MainNet has backoff disabled. Esmeralda enables a cap of 32 at height 860,000, changes to 2 at 869,000 and to 8 at 884,000. Checks starting above zero that cover these rules seed the run with up to five hash-checked preceding headers and fail if those are unavailable. The adjusted target saturates at the algorithm's maximum.

The [C29 check](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/proof_of_work/cuckaroo_pow.rs) binds each set of 42 supplied edges to the header nonce and mining hash. It uses shared vertex IDs before MainNet height 350,000 or Esmeralda height 900,000 and separate sides from each activation height. LocalNet uses separate sides throughout. The summary counts `c29_cycles` and `c29_digest_scores` separately.

The command does not validate RandomX proofs, verify signatures or range proofs, or recalculate state roots from the entire UTXO set. Recheck the pinned constants and vectors before using this verifier across future consensus changes.
