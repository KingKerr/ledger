from ledger.bronze import ingest_file
from ledger.spark import get_spark

HDR = "event_id,emp_id,event_type,effective_date,recorded_date,full_name,dept,level,worker_type,country\n"
GOOD = "E1,EMP00001,HIRE,2026-01-05,2026-01-05,Ann Lee,Engineering,3,employee,US\n"
BAD_TYPE = "E2,EMP00002,PROMOTE,2026-01-05,2026-01-05,,,4,employee,US\n"
BAD_DATE = "E3,EMP00003,HIRE,2026-13-45,2026-01-05,Bo,Sales,2,employee,US\n"
BAD_ORDER = "E4,EMP00004,PROMOTION,2026-02-10,2026-02-01,,,4,,\n"


def _file(tmp_path, text, name="f.csv"):
    p = tmp_path / name
    p.write_text(text)
    return p


def test_bad_rows_quarantined(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    f = _file(tmp_path, HDR + GOOD + BAD_TYPE + BAD_DATE + BAD_ORDER)
    r = ingest_file(spark, "hris", f, lake)
    assert (r["rows_valid"], r["rows_quarantined"]) == (1, 3)
    q = spark.read.format("delta").load(str(lake / "quarantine" / "hris"))
    reasons = " ".join(x["_reason"] for x in q.collect())
    assert "event_type:not_allowed" in reasons and "effective_date:bad_date" in reasons
    assert "rule:recorded_not_before_effective" in reasons


def test_idempotent_rerun(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    f = _file(tmp_path, HDR + GOOD)
    assert ingest_file(spark, "hris", f, lake)["status"] == "ingested"
    assert ingest_file(spark, "hris", f, lake)["status"] == "skipped"
    assert spark.read.format("delta").load(str(lake / "bronze" / "hris")).count() == 1


def test_missing_column_rejects_batch(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    f = _file(tmp_path, "event_id,emp_id\nE1,EMP00001\n")
    r = ingest_file(spark, "hris", f, lake)
    assert r["status"] == "rejected" and "missing_columns" in r["warnings"]


def test_extra_column_warns_but_ingests(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    f = _file(tmp_path, HDR.strip() + ",extra\n" + GOOD.strip() + ",x\n")
    r = ingest_file(spark, "hris", f, lake)
    assert r["status"] == "ingested" and "extra_columns:extra" in r["warnings"]