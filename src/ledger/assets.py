from pathlib import Path

from dagster import MaterializeResult, asset

from ledger.bronze import ingest_pending
from ledger.spark import data_dir, get_spark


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