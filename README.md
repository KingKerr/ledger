# Ledger

A synthetic People-data platform: bitemporal employment and compensation history,
governed access, failure injection, and AI tools that explain the numbers.
All data is synthetic. No real employee data is used.

## Why this exists
People data is small, sensitive and constantly restated. Two reports can disagree for
legitimate reasons (definition, knowledge date, scope), and nobody can tell which.
Ledger makes those differences explicit, testable and explainable.

## What it demonstrates
| Capability | Where | Evidence |
|---|---|---|
| Bitemporal history (valid time and recorded time) | silver tables | `docs/architecture.md` |
| Failure injection and recovery scorecard | `<chaos command>` | `docs/<scorecard>.md` |
| Data contracts, quarantine, quality checks | bronze, `ledger check` | N checks, all passing |
| Governed access: roles, masking, k-anonymity, audit chain | `ledger secure query` | `docs/security.md` |
| Red team of the access layer | `ledger redteam` | X of 11 attacks leak before, 0 after |
| Discrepancy tracer | `ledger trace` | Y of Z seeded cases correct |
| Lineage and grounded Q&A | `ledger ask`, `ledger lineage` | every answer cited or refused |

## Quick start
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
<generate data command>
<ingest/build command>
ledger check
```

## Design decisions
Short bullets with links to `docs/decisions/` (why bitemporal, why versioned metrics, why
deterministic agents instead of an LLM in the loop, why local Spark + Delta).

## Limits
Synthetic data only. Lexical retrieval. The steward role is a service identity. Residual
risks are listed in `docs/security.md`.