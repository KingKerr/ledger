# 0001: Use a free, local-first stack

- Status: accepted
- Date: 2026-12-22

## Context

Ledger is a two-week portfolio project. It has to be reproducible by a reviewer, cost nothing to
run, and use tools a data team would recognise: Spark, Delta tables, and an orchestrator.

## Decision

- **Processing:** PySpark with Delta Lake, run locally in a Python virtualenv. A Databricks Free
  Edition workspace is an optional deploy target for the demo, not a dependency.
- **Orchestration:** Dagster open source, self-hosted.
- **Transformations:** Spark SQL and Python now. dbt Core may be added for gold models.
- **CI:** GitHub Actions.
- **Containers:** Docker is not required. The setup is a virtualenv plus Java.

## Alternatives considered

- **Databricks as the primary environment.** Free Edition has quotas, is non-commercial only, and
  would make the project depend on a hosted account to run.
- **Managed Dagster or dbt plans.** They add recurring cost without adding anything a reviewer
  would value over the open-source versions.
- **A cloud warehouse trial.** Trials expire, which could break the demo.
- **Docker for development.** It adds setup and disk cost without changing the design.

## Consequences

- Anyone can clone the repo and run it for free. The cost is local setup (Python and Java).
- Quota limits on hosted services cannot block development.
- Self-hosted Dagster means running the scheduler ourselves, which is acceptable here.
- Scale claims stay modest. The dataset is synthetic and small, and the docs say so.