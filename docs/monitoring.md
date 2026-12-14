# Monitor an explorer

Use `/api/ready` for routing and `/api/health` for process liveness. Scrape
`/metrics` even when the instance is out of rotation. A successful scrape can
report an unhealthy index. The endpoint reads PostgreSQL without calling a
node or a pool. It exports no block hashes, quarantine reasons, addresses or
hostnames. Restrict access to monitoring infrastructure.

## Prometheus setup

Load [the rules](../monitoring/explorer.rules.yml) under `rule_files`. Use
the job name `tari-explorer` or change the selectors consistently. The
following example uses Prometheus file service discovery. Supply a target
file for each deployment, with the same `network` label on reference node
metrics for that chain. Use a distinct value for each genesis.

```yaml
rule_files:
  - monitoring/explorer.rules.yml

scrape_configs:
  - job_name: tari-explorer
    scrape_interval: 15s
    scrape_timeout: 5s
    metrics_path: /metrics
    file_sd_configs:
      - files: [targets/explorer-*.yml]
```

Replace the address and network placeholders in the target file.

```yaml
- targets: ["<explorer-address>:8080"]
  labels:
    network: "<network>"
    monitor_mempool: "true"
    monitor_templates: "true"
```

Omit both `monitor_*` labels for an index-only deployment. Enable only the
feeds you run. Reserve the `poller` and `algo` labels for the exporter.
Even when the node serves fewer algorithms, the exporter emits all four
template presence flags after a successful query. In that case restrict the
sample-missing and sample-stale alerts to the algorithms you expect to see.
Keep all four presence flags in the metrics-completeness check.
During deliberate backfill set `bootstrap: "true"` to suppress readiness and
verification alerts. Remove it before routing traffic. It leaves quarantine,
scrape and database alerts active.

Validate changes from the repository root. The supplied tests exercise
firing, recovery, missing feeds, incomplete scrapes, clock skew and opt-in behavior.

```sh
promtool check rules monitoring/explorer.rules.yml
promtool test rules monitoring/explorer.test.yml
```

## Read a scrape

All samples are gauges. Timestamps are integer Unix seconds. The server
allows two seconds for index checks and another 500 ms per optional feed.
Each feed is read independently, so two observations can span a publication.

| Gauge | Meaning |
| --- | --- |
| `explorer_ready` | 1 when the same checks as `/api/ready` pass. 0 includes unavailability. |
| `explorer_index_check_success` | 1 when the schema and checkpoint are readable and the published tip matches. A healthy empty database also passes this check. |
| `explorer_index_initialized` | 1 for a published checkpoint. Genesis at height zero counts. |
| `explorer_quarantined` | 1 when quarantine is confirmed. Treat an unavailable reading as unknown. |
| `explorer_index_start`, `explorer_index_height` | Inclusive coverage, emitted only for an initialized index with a successful check. |
| `explorer_index_revision` | Checkpoint revision. It can advance without a change in height. |
| `explorer_verification_present`, `explorer_last_verified_seconds` | Presence flag and timestamp of the most recent successful verification. A missing timestamp is omitted. |
| `explorer_poller_query_success{poller}` | Successful lookup for `mempool` or `template`. A failed query suppresses that feed's sample gauges. |
| `explorer_poller_sample_present{poller,algo}` | Presence after a successful query. Mempool uses `algo="all"`. Templates expose one series each for RXM, RXT, SHA3X and C29. |
| `explorer_poller_last_sample_seconds{poller,algo}` | Timestamp only when a sample exists. An empty observed mempool still has a timestamp. |

A failed index check suppresses checkpoint fields, with one exception for a
confirmed quarantine. Avoid replacing missing values with zero in dashboards.
The mempool query seeks the newest timestamp. Template queries seek the
next height and current parent hash per algorithm. Advancing the index can
briefly leave no matching template. Unchanged targets refresh on successful
polls. Each algorithm's observation time is the time its template RPC
succeeded. A slow or failed RPC for an earlier algorithm can delay the next
poll. The separate difficulty poller writes only changed last-mined data,
so supervise its process and logs directly. Its row age cannot distinguish a
quiet chain from a failed process.

## Respond to alerts

The example group evaluates every 15 seconds. Adjust thresholds when the
configured poll intervals change. Keep the readiness limit of 90 seconds
and the template display limit of 15 seconds in mind. Group related alerts by
network and instance. The longer readiness and feed timers keep running when
failure causes change, so a persistent outage can fire multiple alerts.

| Signal | Trigger | First action |
| --- | --- | --- |
| Quarantined | Immediate | Remove from live traffic. Preserve the checkpoint and logs. Follow [recovery guidance](operations.md). |
| Scrape missing | 1 minute with failed scrapes, missing readiness series or an empty job | Check target discovery, connectivity and the metrics path. Compare discovered targets against inventory to catch one removed target among several. |
| Index check failed | 30 seconds | Check DB reachability, migrations and checkpoint consistency. |
| Verification missing or stale | Missing on a published index for 1 minute, or older than 60 seconds or over 5 seconds ahead for 15 seconds | Compare clocks, indexer logs and an independent synchronized node. |
| Not ready | 2 minutes outside bootstrap, excluding known quarantine | Inspect checkpoint coverage, accumulated work and verification. Keep readiness gating in place. |
| Poller metrics missing | 1 minute with an incomplete set of metrics for an enabled feed on a reachable explorer | Check the exporter revision, scrape path and metric relabeling. Each enabled feed needs a query status, presence flags after success and timestamps for present samples. |
| Poller unavailable | 2 minutes without any fresh sample for a monitored feed on a reachable explorer | Check the feed even if missing samples and failed queries alternate. One fresh algorithm clears this aggregate warning. Check individual algorithms separately. |
| Poller query failed | 30 seconds | Check DB latency, permissions and stored timestamps. |
| Poller sample missing | 1 minute | Check poller configuration, node permissions and template parent agreement. |
| Poller sample stale | For 30 seconds, age exceeds 90 seconds for mempool, 15 seconds for templates, or the clock leads by over 5 seconds | Check poller health and clock synchronization. Never backdate observations to fill a gap. |

## Compare with an independent reference

Verification against the configured nodes cannot detect an entire fleet
following a stale branch. Export two gauges from an independent, synchronized
reference on the same genesis. The example assumes `reference_height` and
`reference_observed_seconds` have identical labels. Timestamp the successful
node query, even if the height is unchanged. Supply the deployment's own
exporter and metric names before enabling these additional alerts.

For example, alert when the absolute height difference stays above three
blocks for five minutes. This assumes one trusted reference per network.
The freshness filter excludes observations older than a minute or more than
five seconds ahead.

```promql
abs(
  explorer_index_height{job="tari-explorer",network!="",bootstrap!="true"}
  - on(network) group_left
  max by(network) (
    reference_height{network!=""}
    and (time() - reference_observed_seconds <= 60)
    and (reference_observed_seconds - time() <= 5)
  )
) > 3
```

Alert separately on a missing fresh reference for one minute. Otherwise
a missing right-hand side would silence the comparison.

```promql
up{job="tari-explorer",network!=""} == 1
unless on(network) (
  reference_height{network!=""}
  and (time() - reference_observed_seconds <= 60)
  and (reference_observed_seconds - time() <= 5)
)
```

Equal heights can hide different branches. Compare hashes and accumulated
work directly before deciding whether recovery is necessary. Route scheduled
audit failures through the job supervisor even if all gauges are green.
