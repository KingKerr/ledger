from pathlib import Path

from dagster import Backoff, Config, Failure, MaterializeResult, RetryPolicy, asset

from ledger.bronze import ingest_pending
from ledger.gold import build_gold
from ledger.silver import build_comp_history, build_employment_history
from ledger.spark import data_dir, get_spark

RETRY = RetryPolicy(max_retries=2, delay=10, backoff=Backoff.EXPONENTIAL)


class IngestConfig(Config):
    months: list[str] = []
    force: bool = False


def _lake() -> Path:
    return Path(data_dir()) / "lakehouse"


def _ingest(source: str, cfg: IngestConfig) -> MaterializeResult:
    res = ingest_pending(get_spark(), source, Path(data_dir()) / "landing", _lake(),
                         months=cfg.months or None, force=cfg.force)
    rejected = [r for r in res if r["status"] == "rejected"]
    meta = {"batches_ingested": sum(r["status"] == "ingested" for r in res),
            "batches_skipped": sum(r["status"] == "skipped" for r in res),
            "batches_rejected": len(rejected),
            "rows_quarantined": sum(r["rows_quarantined"] for r in res)}
    if rejected:
        raise Failure(description=f"{len(rejected)} batch(es) rejected by contract",
                      metadata={**meta, "reasons": "; ".join(r["warnings"] for r in rejected)},
                      allow_retries=False)
    return MaterializeResult(metadata=meta)


@asset(group_name="bronze", retry_policy=RETRY)
def bronze_hris(config: IngestConfig) -> MaterializeResult:
    return _ingest("hris", config)


@asset(group_name="bronze", retry_policy=RETRY)
def bronze_comp(config: IngestConfig) -> MaterializeResult:
    return _ingest("comp", config)


@asset(group_name="bronze", retry_policy=RETRY)
def bronze_ats(config: IngestConfig) -> MaterializeResult:
    return _ingest("ats", config)


@asset(group_name="silver", deps=[bronze_hris], retry_policy=RETRY)
def silver_employment_history() -> MaterializeResult:
    return MaterializeResult(metadata={"rows": build_employment_history(get_spark(), _lake())})


@asset(group_name="silver", deps=[bronze_comp, bronze_hris], retry_policy=RETRY)
def silver_comp_history() -> MaterializeResult:
    return MaterializeResult(metadata=build_comp_history(get_spark(), _lake()))


@asset(group_name="gold", deps=[silver_employment_history, bronze_ats], retry_policy=RETRY)
def gold_metrics() -> MaterializeResult:
    return MaterializeResult(metadata=build_gold(get_spark(), _lake()))