# Failure-recovery runbook

Commands assume the virtualenv is active and `data/` is the working data directory.

## Quick triage

```bash
ledger check                   # runs every quality check; exit code 1 on ERROR
ledger batches hris            # recent ingest attempts, with status and quarantine counts
ledger table-history silver employment_history   # Delta versions of any table
```

## Scenarios

| Symptom | Likely cause | Recovery |
|---|---|---|
| Bronze asset fails with "batch(es) rejected by contract" | Schema drift: a required column is missing | Read `ingest_log` (`ledger batches <source>`), fix the file or version the contract, re-land, then `ledger ingest <source> --month YYYY-MM`. Retries are disabled because a bad file cannot fix itself. |
| `quarantine_rate` check fails (ERROR) | A batch with many bad rows | Group `_reason` in `quarantine/<source>` to find the cause. Find the batch id with `ledger batches`, run `ledger purge <source> <batch_id>`, fix the source, re-land, re-ingest. Silver stays blocked until the check passes. |
| `freshness` warns | No recent batches | Check the upstream delivery. This is a WARN and does not block. |
| Silver check fails (`unique_keys`, `interval_integrity`) | Bug in the build or a corrupted table | Do not run gold. Inspect with `table-history`, restore the previous version, then rebuild silver. |
| `headcount_reconciles_to_source` fails | Silver logic differs from a recount of the raw events | The metadata lists the first mismatching months. Compare the raw events for those months against silver's `as_of` view. |
| Gold check fails | Bad gold publish | `ledger restore gold metrics_monthly --version N`, fix the cause, rebuild with `ledger gold`. |
| Transient Spark or IO error | Environment hiccup | Assets retry twice with exponential backoff. If retries are exhausted, rerun the asset. |

## Reprocess a month

```bash
ledger ingest hris --month 2026-03 --force
```

Dagster equivalent:

```bash
dagster asset materialize -m ledger.definitions --select bronze_hris \
  --config-json '{"ops": {"bronze_hris": {"config": {"months": ["2026-03"], "force": true}}}}'
```

Reprocessing is idempotent: a batch's rows are deleted and reloaded, so counts do not double.

## Roll back a table

```bash
ledger table-history gold metrics_monthly
ledger restore gold metrics_monthly --version 3
```

After restoring a silver table, rebuild gold so it matches.

## Rebuild everything

Silver and gold are deterministic full rebuilds from bronze:

```bash
ledger silver && ledger gold && ledger check
```

## Principles

- Bad data is stopped at the cheapest layer: contract validation, then blocking checks on bronze and silver.
- Nothing is destroyed silently. Quarantine keeps rejected rows, purges are logged, and Delta keeps table history.
- Every recovery path ends with `ledger check`.