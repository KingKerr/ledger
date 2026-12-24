# Ledger

A synthetic People-data platform: bitemporal employment and compensation history, governed access, failure injection, and AI tools that explain the numbers.
All data is synthetic. No real employee data is used.

## Why this exists
People data is small, sensitive and constantly restated. Two reports can disagree for
legitimate reasons (definition, knowledge date, scope), and nobody can tell which.
Ledger makes those differences explicit, testable and explainable.

## What it demonstrates
| Capability | Where | Evidence |
|---|---|---|
| Bitemporal history (valid time and recorded time) | `ledger silver`, `ledger as-of`, `ledger restate` | [architecture](docs/architecture.md), [bitemporal notes](docs/bitemporal.md) |
| Failure injection and recovery scorecard | `ledger chaos run` | [scorecard](docs/chaos_scorecard.md): 8 scenarios, all matched expectations; faults contained in 10-18 s; 1 documented blind spot. [Ablation without the volume check](docs/chaos_scorecard_no_volume.md):
`truncated_delivery` changes from contained to caught_late (detected after 10.7 s instead of 4.0 s, with rows affected rising from 0 to 480), because silver and gold were rebuilt from a 75%-short delivery before a downstream referential check caught it. |
| Data contracts, quarantine, quality checks | `ledger ingest`, `ledger check` | 16 checks, all passing |
| Governed access: roles, masking, k-anonymity, audit chain | `ledger secure query`, `ledger secure verify-audit` | [security](docs/security.md) |
| Red team of the access layer | `ledger redteam` | [report](docs/redteam_report.md): 8 of 11 attacks leak against the weakened policy, 0 of 11 against the hardened one |
| Discrepancy tracer | `ledger trace`, `ledger trace-eval` | [evaluation](docs/tracer_eval.md): 7 of 7 seeded cases correct |
| Lineage and grounded Q&A | `ledger ask`, `ledger lineage` | Every answer is cited or refused; [AI layer notes](docs/ai_layer.md) |

## Quick start
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ledger generate
ledger land
ledger ingest
ledger silver
ledger gold
ledger check
pytest -q
```
Requires Java for Spark. Tested on Python 3.12 and macOS. The first Spark run downloads
the Delta package. See [runbook](docs/runbook.md) for details.

## Try it
```bash
ledger metric headcount
ledger trace-eval
ledger ask ana "What is affected if bronze.hris fails?"
ledger ask ana "What is the salary of EMP00001?"      # refused for this role
ledger secure verify-audit
```

## Design decisions
See [docs/decisions](docs/decisions/) for why bitemporal history, versioned metrics,
deterministic agents instead of an LLM in the loop, and local Spark + Delta.

## Limits
- Synthetic data only. Retrieval is lexical, not semantic.
- The steward role is a service identity and must not be exposed to end users.
- `silent_salary_scaling` is a known blind spot: 15% of salaries scaled by 1.8x with
  plausible values goes undetected. A distribution or change-rate check on compensation
  would be the next control.
- The ATS feed thins out in the final months of the synthetic data:
  [decision record](docs/decisions/ats-tail-thins-out.md).
- Batch-volume checks run per delivery (Dagster asset checks, chaos harness). `ledger check`
  covers whole-lake health and does not include them.
- Residual access risks are listed in [security](docs/security.md).