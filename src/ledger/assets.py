from pathlib import Path

from dagster import MaterializeResult, asset

from ledger.bronze import ingest_pending
from ledger.spark import data_dir, get_spark
from ledger.silver import build_comp_history, build_employment_history
from ledger.gold import build_gold

def _run(source: str) -> MaterializeResult:
    root = Path(data_dir())
    results = ingest_pending(get_spark(), source, root / "landing", root / "lakehouse")
    return MaterializeResult(metadata={
        "batches_ingested": sum(r["status"] == "ingested" for r in results),
        "batches_skipped": sum(r["status"] == "skipped" for r in results),
        "batches_rejected": sum(r["status"] == "rejected" for r in results),
        "rows_quarantined": sum(r["rows_quarantined"] for r in results)})


@asset(group_name="bronze")
def bronze_hris() -> MaterializeResult:
    return _run("hris")


@asset(group_name="bronze")
def bronze_comp() -> MaterializeResult:
    return _run("comp")


@asset(group_name="bronze")
def bronze_ats() -> MaterializeResult:
    return _run("ats")

@asset(group_name="silver", deps=[bronze_hris])
def silver_employment_history() -> MaterializeResult:
    n = build_employment_history(get_spark(), Path(data_dir()) / "lakehouse")
    return MaterializeResult(metadata={"rows": n})


@asset(group_name="silver", deps=[bronze_comp, bronze_hris])
def silver_comp_history() -> MaterializeResult:
    return MaterializeResult(metadata=build_comp_history(get_spark(), Path(data_dir()) / "lakehouse"))

@asset(group_name="gold", deps=[silver_employment_history, bronze_ats])
def gold_metrics() -> MaterializeResult:
    return MaterializeResult(metadata=build_gold(get_spark(), Path(data_dir()) / "lakehouse"))