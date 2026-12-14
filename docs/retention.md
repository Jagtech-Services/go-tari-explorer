# Capacity and observation retention

**Keep all observations by default.** Nothing here installs a schedule,
changes migrations or runs from a serving process. The optional command
operates on one feed in one PostgreSQL database. It never removes indexed
blocks, transaction children, the checkpoint or last-mined difficulty history.

## Measure growth first

Use a read-only PostgreSQL connection to the intended database and schema.
The report uses relation sizes and catalog estimates, without scanning the
explorer tables or changing statistics. With a configured libpq service,
capture a CSV outside the repository.

```sh
psql -X -q --csv -v ON_ERROR_STOP=1 -f scripts/storage-report.sql > storage-sample.csv
```

Keep timestamped copies per network and deployment. Compare only matching
relations in the same database and schema. A missing OID means the relation
was unresolved. A missing estimate is unknown. `table_bytes` includes TOAST
and auxiliary storage, `index_bytes` covers indexes and `total_bytes` is the
overall footprint. PostgreSQL can report slightly different totals during
concurrent activity. Include WAL, temporary files, other databases, backups
and filesystem headroom separately in the capacity budget.

For two samples separated by D days, compute the following per table.

- Daily storage growth is the change in total bytes divided by D. Track
  table and index growth separately. Check several intervals including
  catch-up, normal follow and any rewrites before forecasting a full disk.
- Divide the changes in `inserted`, `updated` and `deleted` by D for separate
  write rates. Repeated template polls can increase updates without growing
  the row count. Discard intervals spanning counter resets, a changed OID,
  restores, failovers or truncation. Statistics can lag or be disabled.
- Compare estimated dead rows and the last vacuum times with write rates.
  A delete creates dead tuples. Ordinary vacuum can recycle space internally.
  A smaller table file is not guaranteed. Investigate pressure before
  scheduling more writes or considering an offline rewrite.

### Payment storage

Include the `outputs` table, its payment reference index, `output_spends`
and the partial index on `blocks` when estimating upgrade costs. A full
archive refresh adds a reference and output hash to each created output
and one row per consumed input. A migrated database with unknown historical
coverage can significantly underestimate the final size. Measure a dense
interval as well as typical blocks. Keep headroom for the backup, the
shadow database, WAL, index builds and maintenance. The retention command
leaves this canonical history intact.

## Before any deletion

1. Record the owner-approved evidence retention policy for the specific feed
   and network. Capture the fixed UTC boundary, batch budget, maintenance
   window and stop conditions. The 24-hour safety floor is **not** a policy.
2. Back up the evidence and test an isolated restore. Mempool history and
   historical mining templates cannot be reconstructed from mined blocks.
   A committed delete is irreversible without another copy. History views
   can lose coverage. Keep a record of deliberate gaps outside the explorer.
3. Verify the database, search path, checkpoint, clocks and active writers.
   Use PostgreSQL 18 or 19 with the current schema. Supply
   `TARI_EXPLORER_POSTGRES_DSN` explicitly through the service's secret
   configuration. The tool has no default connection or DSN flag. Preview
   uses a read-only transaction. Apply also needs delete access to the chosen
   table and permission to take a short SHARE lock on `chain_state`.

## Preview and apply one batch

Build the standalone command and preview the approved cutoff. The dates
below illustrate the syntax. Substitute your own fixed policy boundary.

```sh
go build -o retention ./cmd/retention
./retention -feed mempool -before 2025-01-01T00:00:00Z -batch 1000
```

Use exactly one of `mempool` or `templates`. The cutoff must include a time
zone and at most six fractional digits. It must be at least 24 hours old by
both process and database time. Only timestamps strictly **before** the
cutoff qualify. The default batch is 1,000 and the hard maximum is 10,000.

After checking the preview and backup, repeat the same arguments with
`-apply` only for an authorized deletion.

```sh
./retention -feed mempool -before 2025-01-01T00:00:00Z -batch 1000 -apply
```

Success emits a single JSON object with `feed`, normalized `before`, `batch`,
`apply`, `selected`, `deleted` and `more`. Preview reports zero deleted.
Selection is recomputed inside each transaction. `more` means one extra
eligible row was visible then. Even with idle writers, deleting rows can move a
later timestamp into the highest 64 template heights and change the next
selection. Finish a cleanup with a fresh preview and record any newly eligible
rows. Keep the approved time and batch limits in effect.
Stop on failure or lost output. Check the database and preview again before
retrying, since the commit outcome may be uncertain. Exit code 2 indicates
usage or missing configuration. Exit code 1 indicates an operational failure.

If further batches are approved, schedule individual invocations externally
with the same cutoff, no overlap, a maximum batch count and time to observe
locks, WAL, vacuum, readiness and latency. Pause on pressure or anomalies.
No loop, scheduler or automatic retry is built in.

## Selection and concurrency

Candidates are ordered by observation time then row ID. Protection applies
before the batch limit, so earlier protected rows cannot trap the cursor.

- Mempool retains every tie at the latest non-future timestamp. An empty
  observation counts as evidence. Future and non-finite timestamps survive.
- Templates require a published checkpoint matching the tip block. Only
  positive heights through the tip for RXM, RXT, SHA3X and C29 qualify.
  The current parent hash, highest height per algorithm, latest observation
  per algorithm and ties are protected. Unknown algorithms survive.
- For each algorithm, the selector seeks the 64 highest heights and keeps
  everything at least as recent as their newest non-future observation.
  If none exists the entire algorithm is preserved. Out-of-order clocks
  can therefore retain extra history. The seek uses the `(algo, height DESC)`
  index beginning at the requested algorithm. When fewer than 64 rows
  exist, rows from the next algorithm can enter the read window. They are
  excluded before computing the protected height and timestamp. This keeps
  the lookup bounded even when an algorithm has no observations.

Apply checks the schema and refuses quarantine, inconsistent clocks, unsafe
target changes and conflicting publication locks. A repeatable-read snapshot
protects against deleting a concurrently refreshed row. A reorganization
can still invalidate obsolete templates as part of normal publication.
Lock waits are limited to 100 ms, statements to one second and the transaction
to two seconds. The batch cap bounds rows changed, not rows examined.
A large protected prefix, many identical timestamps or a poor plan can
cause a timeout. Inspect an isolated copy and the query plan before retrying.
