import shutil
from datetime import datetime, timedelta

from delta import DeltaTable
from pyspark.sql import functions as F

from ledger import quality as q
from ledger.bronze import ingest_file, ingest_pending, purge_batch

HDR = "event_id,emp_id,event_type,effective_date,recorded_date,full_name,dept,level,worker_type,country\n"


def _copy(env, tmp_path):
    spark, lake, _ = env
    dst = tmp_path / "lake"
    shutil.copytree(lake, dst)
    return spark, dst


def _p(lake, rel):
    return str(lake / rel)


def test_clean_lake_has_no_errors(env):
    spark, lake, _ = env
    out = q.run_all(spark, lake)
    assert len(out) == 16
    assert not [o for o in out if not o.passed and o.severity == "ERROR"], out


def test_quarantine_spike_is_error_then_purge_recovers(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    bad = tmp_path / "bad.csv"
    bad.write_text(HDR + "".join(
        f"EBAD{i},BAD,PROMOTE,2026-13-45,2026-01-01,,,9,x,US\n" for i in range(600)))
    r = ingest_file(spark, "hris", bad, lake)
    o = q.check_quarantine_rate(spark, lake, "hris")
    assert not o.passed and o.severity == "ERROR"
    purge_batch(spark, lake, "hris", r["batch_id"])
    assert q.check_quarantine_rate(spark, lake, "hris").passed
    assert ingest_file(spark, "hris", bad, lake)["status"] == "ingested"


def test_force_reprocess_is_idempotent(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    f = tmp_path / "one.csv"
    f.write_text(HDR + "E900001,EMP90001,HIRE,2026-01-05,2026-01-05,Ann Lee,Sales,3,employee,US\n")
    assert ingest_file(spark, "hris", f, lake)["status"] == "ingested"
    assert ingest_file(spark, "hris", f, lake)["status"] == "skipped"
    before = spark.read.format("delta").load(_p(lake, "bronze/hris")).count()
    assert ingest_file(spark, "hris", f, lake, force=True)["status"] == "ingested"
    assert spark.read.format("delta").load(_p(lake, "bronze/hris")).count() == before


def test_months_filter_only_touches_selected_files(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    (tmp_path / "landing/hris").mkdir(parents=True)
    for m in ("2026-01", "2026-02"):
        (tmp_path / f"landing/hris/hris_{m}.csv").write_text(HDR)
    res = ingest_pending(spark, "hris", tmp_path / "landing", lake, months=["2026-02"])
    assert len(res) == 1


def test_stale_data_warns(env):
    spark, lake, _ = env
    o = q.check_freshness(spark, lake, "hris", now=datetime.now() + timedelta(days=10))
    assert not o.passed and o.severity == "WARN"


def test_duplicate_key_detected(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    p = _p(lake, "silver/employment_history")
    spark.read.format("delta").load(p).limit(1).write.format("delta").mode("append").save(p)
    assert not q.check_unique_keys(spark, lake, "employment_history").passed


def test_broken_interval_detected(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    DeltaTable.forPath(spark, _p(lake, "silver/employment_history")).update(
        "emp_id = 'EMP00001'", {"valid_to": "valid_from"})
    assert not q.check_interval_integrity(spark, lake, "employment_history").passed


def test_missing_history_breaks_reconciliation(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    DeltaTable.forPath(spark, _p(lake, "silver/employment_history")).delete(
        "worker_type = 'employee' AND dept = 'Engineering'")
    assert not q.check_headcount_reconciliation(spark, lake).passed


def test_orphan_comp_detected(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    p = _p(lake, "silver/comp_history")
    (spark.read.format("delta").load(p).limit(1).withColumn("emp_id", F.lit("EMP99999"))
     .write.format("delta").mode("append").save(p))
    assert not q.check_comp_referential_integrity(spark, lake).passed


def test_tampered_gold_slice_detected(env, tmp_path):
    spark, lake = _copy(env, tmp_path)
    DeltaTable.forPath(spark, _p(lake, "gold/metrics_monthly")).update(
        "metric = 'headcount' AND dept = 'Engineering'", {"value": "value + 1"})
    assert not q.check_dept_sums(spark, lake).passed


def test_dagster_definitions_import():
    from ledger.definitions import defs

    assert defs is not None