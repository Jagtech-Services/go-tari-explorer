# Corroborating headers with a second Tari peer

Add `-header-witness host:port` to a [frozen database comparison](reconcile.md) when another synchronized node can supply historical headers and difficulty observations. A pruned peer can provide this evidence. The primary archive must still provide every requested block body.

For example, when the same archive supplied the index, prepare the read-only DSN and indexing source list as described in the [reconciliation guide](reconcile.md#prepare-the-comparison). Run the following with the appropriate network and endpoints.

```sh
./reconcile -network 0 -archive archive.example:18142 \
  -header-witness witness.example:18142 -allow-same-source \
  -full -batch-size 20 -timeout 24h > mainnet-corroboration.jsonl
```

This run remains **diagnostic** even if every header agrees. Only use `-independent` when the body archive itself meets the independent sourcing requirements. The witness cannot verify historical output commitments, kernel signatures, pool attribution or the completeness of pruned bodies. Review a bounded sample with `-from H -to H` in place of `-full` before scheduling a long scan.

Use separate, stable, trusted gRPC endpoints over protected transport. The command rejects identical normalized archive and witness addresses. Verify ownership, aliases and upstream sharing separately. The witness requires `GetVersion`, `GetTipInfo`, `ListHeaders` and `GetNetworkDifficulty`. It must be synchronized even if the archive uses the LocalNet sync exemption. A mismatch, incomplete stream or unavailable witness fails the comparison.

## Coverage

The command pins the witness network, genesis, database checkpoint hash and interval end. It checks the witness tip and cumulative work, permits normal extension and rechecks the original tip, checkpoint and interval end after the database replay. The two peers serve each bounded batch concurrently. Each peer has its own transient-read retries under the shared overall deadline. A terminal fetch error cancels the other fetch for that page.

By default the verifier finishes each page before requesting another. [Prefetch](reconcile.md#run) allows up to two pages per peer. It requires a zero `-batch-interval` and can double the number of decoded pages in memory. Only the ordered comparison updates the witness pruning boundary, counters and digest. Discarded later pages contribute no observations or retries. Use the default if either peer needs slower requests.

[`-split-on-timeout`](reconcile.md#recovering-dense-archive-pages) applies only to reads from the body archive. The witness supplies the complete original range with its own normal retries. A failed witness request cannot trigger a split. The verifier checks any recovered archive page against the original witness observations in height order. A failed recovery contributes no witness rows.

Every height must supply the same full protobuf header, achieved difficulty, reward including fees and kernel count. Every height above genesis must also supply exactly one raw and adjusted target with matching timestamp and algorithm. Confirmation depth and estimated hashrates can vary with node tip and request window.

Tari v6.3.0 [prunes through the reported height](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/core/src/chain_storage/blockchain_database.rs#L5878-L5894). This can reduce even a partially retained block's coinbase list. At or below that height a witness can omit coinbases. The reported count must equal the number of extras, including empty byte strings. The [block builder sorts outputs](https://github.com/tari-project/tari/blob/c0055e8d9666baf89da380e95a93dc9a852e0b38/base_layer/node_components/src/blocks/block.rs#L239-L245), so surviving extras must appear in the archive in the same order and with sufficient multiplicity. An added, changed or reordered entry fails the comparison. Above the pruning boundary the count and ordered extras must match exactly. If a discrepancy appears above the last recorded boundary, the verifier refreshes the synchronized witness and rechecks the boundary before deciding. Pruning never excuses missing headers, targets, rewards or kernel counts.

## Read the evidence

Check the process status and the [main manifest](reconcile.md#interpret-the-json-lines-manifest) first. A witness run adds a `header_witness_start` record and cumulative `header_witness_running_sha256` and `header_witness_pruned_differences` fields to each completed batch. In the final `summary.header_witness`, require all of the following.

- `complete=true`, expected endpoint fingerprint and genesis, plus both `start` and `end` peer observations.
- `headers` equals the inclusive range length. `targets` equals that length less one if genesis was included. Compare `kernels` and the exact decimal `rewards_micro_minotari` to the main archive totals.
- `coinbase_heights_matched + pruned_coinbase_heights_different` equals `targets`. Inspect the first and last differing heights, `pruned_coinbase_heights_reduced` (must equal `pruned_coinbase_heights_different` on success), and the total shortfall in `pruned_extras_missing`. `retries` counts witness retries separately.
- `sha256` equals `archive_sha256` within the witness object. These digests cover only the corroborated fields. They differ in scope from the full indexed block digests.

The witness and archive each hash records in ascending height order with SHA-256. Each record starts with the deterministic Go protobuf encoding length and bytes of `BlockHeader`, then achieved difficulty, reward, kernel count, raw target and adjusted target. The length and all five numbers are unsigned 64-bit little-endian integers. Both targets encode as zero at genesis. The digest excludes prunable coinbase fields. Compare runs using the same binary revision.
