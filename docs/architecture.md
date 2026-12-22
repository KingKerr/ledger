# Ledger architecture

Ledger is a People data platform built on synthetic HR data. It shows how to build trustworthy,
reproducible datasets from messy source systems that contain sensitive information.

## Data flow

```mermaid
flowchart LR
    subgraph Sources["Synthetic sources"]
        HRIS[HRIS events]
        COMP[Comp events]
        ATS[ATS applications]
    end
    GEN[Generator + anomaly manifest] --> Sources
    Sources --> LAND[Landing: monthly batches]
    LAND --> CON{Contract validation}
    CON -- valid rows --> BR[(Bronze: raw strings + batch metadata)]
    CON -- bad rows --> QU[(Quarantine)]
    CON -- bad batch --> LOG[(Ingest log: rejected)]
    BR --> SI[(Silver: deduped, typed, bitemporal history)]
    SI --> REJ[(Silver rejects)]
    SI --> GO[(Gold: versioned metrics)]
    GO --> AI[Discrepancy tracer + lineage Q&A]
    DAG[Dagster] -. orchestrates .-> BR
    DAG -. orchestrates .-> SI
    DAG -. orchestrates .-> GO
```

## Layers and status

| Layer | What it holds | Status |
|---|---|---|
| Generator | Deterministic synthetic HRIS, comp, and ATS feeds, ground-truth headcount, anomaly manifest | Built |
| Landing | Monthly CSV batches per source | Built |
| Contracts | YAML schema, allowed values, patterns, ranges, cross-field rules per source | Built |
| Bronze | Raw string columns plus `_batch_id`, `_source_file`, `_ingested_at`; append-only | Built |
| Quarantine | Rows that failed contract checks, with `_reason` | Built |
| Silver | Typed, deduplicated, bitemporal history tables and a rejects table | Built |
| Gold | Versioned metric definitions (headcount, attrition, time-to-hire) | Planned |
| Quality and recovery | Dagster asset checks, backfills, failure runbook | Planned |
| Chaos harness | Failure injectors and a caught-vs-missed scorecard | Planned |
| Security | Roles, column masking, row filters, audit log, red-team suite | Planned |
| AI layer | Discrepancy tracer, lineage Q&A | Planned |

## Design principles

- **Raw first.** Bronze keeps everything as received. Typing and cleaning happen in silver, so
  nothing is lost and every decision can be replayed.
- **Reject early, explain why.** Row-level problems go to quarantine with machine-readable reasons.
  Structural problems (missing columns) reject the whole batch. Extra columns warn but ingest.
- **Idempotent by construction.** A batch id is the hash of the file contents. Re-running a batch
  is skipped, and re-processing a batch deletes its rows before appending.
- **History is data, not overwrites.** Silver never updates rows in place. It rebuilds history from
  an event log, so corrections and late arrivals are restatements, not mutations
  (see [bitemporal.md](bitemporal.md)).
- **Ground truth is separate.** The generator writes independent truth tables and an anomaly
  manifest, so tests and the chaos scorecard check against known answers.

## Tables

| Table | Path under `data/lakehouse/` | Grain |
|---|---|---|
| `bronze/{hris,comp,ats}` | Delta | One row per delivered record |
| `quarantine/{hris,comp,ats}` | Delta | One row per failed record |
| `ops/ingest_log` | Delta | One row per batch attempt |
| `silver/employment_history` | Delta | Employee x valid interval x knowledge interval |
| `silver/comp_history` | Delta | Employee x valid interval x knowledge interval |
| `silver/rejects_comp` | Delta | One row per rejected comp event |

## Runtime

Python 3.12 virtualenv, PySpark with Delta Lake running locally, and Dagster for orchestration.
There is no paid infrastructure (see [decision 0001](decisions/0001-free-stack.md)).

## Repository map
contracts/ source data contracts (YAML)
src/ledger/ generator, contract, bronze, silver, CLI, Dagster assets
tests/ unit tests plus a reconciliation test against ground truth
docs/ architecture, bitemporal model, decision records