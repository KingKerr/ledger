import random

import pandas as pd
import pytest

from ledger import quality as q
from ledger.bronze import ingest_file, purge_batch
from ledger.chaos import SCENARIOS, Ctx, build_baseline, run_scenario
from ledger.spark import get_spark

HDR = ("event_id,emp_id,event_type,effective_date,recorded_date,"
       "full_name,dept,level,worker_type,country\n")


def _ctx(n=200):
    hris = pd.DataFrame({
        "event_id": [f"E{i}" for i in range(n)],
        "emp_id": [f"EMP{i:05d}" for i in range(n)],
        "event_type": ["HIRE"] * (n // 2) + ["PROMOTION"] * (n // 2),
        "effective_date": "2026-10-05", "recorded_date": "2026-10-05",
        "full_name": "A B", "dept": "Sales", "level": "3",
        "worker_type": "employee", "country": "US"})
    comp = pd.DataFrame({
        "event_id": [f"E{i}" for i in range(n)],
        "emp_id": [f"EMP{i:05d}" for i in range(n)],
        "event_type": "HIRE", "effective_date": "2026-10-05", "recorded_date": "2026-10-05",
        "salary": "100000.0", "corrects_event_id": None})
    return Ctx({"hris": hris, "comp": comp, "ats": pd.DataFrame()}, random.Random(1))


def test_missing_column_drops_level():
    mods, _ = SCENARIOS["missing_column"].inject(_ctx())
    assert "level" not in mods["hris"].columns


def test_extra_column_added():
    mods, _ = SCENARIOS["extra_column"].inject(_ctx())
    assert "cost_center" in mods["hris"].columns


def test_null_spike_only_hits_hires():
    mods, _ = SCENARIOS["null_spike"].inject(_ctx())
    d = mods["hris"]
    assert d.loc[d.event_type == "HIRE", "dept"].isna().all()
    assert d.loc[d.event_type != "HIRE", "dept"].notna().all()


def test_truncated_keeps_a_quarter():
    mods, _ = SCENARIOS["truncated_delivery"].inject(_ctx())
    assert len(mods["hris"]) == 50


def test_duplicates_add_a_quarter():
    mods, _ = SCENARIOS["duplicate_rows"].inject(_ctx())
    assert len(mods["hris"]) == 250 and len(mods["comp"]) == 250


def test_salary_scaling_changes_fifteen_percent():
    ctx = _ctx()
    mods, _ = SCENARIOS["silent_salary_scaling"].inject(ctx)
    assert (mods["comp"]["salary"] != ctx.delivery["comp"]["salary"]).sum() == 30


def _rows(n, tag, bad=0):
    good = "".join(
        f"E{tag}{i:04d},EMP{tag * 1000 + i + 1:05d},HIRE,2026-01-05,2026-01-05,"
        f"Ann Lee,Sales,3,employee,US\n" for i in range(n - bad))
    badr = "".join(f"E{tag}9{i:03d},EMP00001,PROMOTE,2026-01-05,2026-01-05,,,3,,\n"
                   for i in range(bad))
    return HDR + good + badr


def test_quarantine_rate_is_per_batch_not_diluted(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    big, bad = tmp_path / "big.csv", tmp_path / "bad.csv"
    big.write_text(_rows(300, 1))
    bad.write_text(_rows(20, 2, bad=6))
    ingest_file(spark, "hris", big, lake)
    ingest_file(spark, "hris", bad, lake)
    o = q.check_quarantine_rate(spark, lake, "hris")
    assert not o.passed and o.severity == "ERROR"


def test_batch_volume_flags_truncation_and_spikes(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    for i, name in enumerate(["2025-Q1", "2025-Q2", "2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2"], 1):
        f = tmp_path / f"hris_{name}.csv"
        f.write_text(_rows(20, i))
        ingest_file(spark, "hris", f, lake)
    target = tmp_path / "hris_delivery.csv"
    for n, passed, severity in [(24, True, None), (4, False, "ERROR"), (10, False, "WARN"),
                                (40, False, "WARN"), (60, False, "ERROR")]:
        target.write_text(_rows(n, 10 + n))
        r = ingest_file(spark, "hris", target, lake)
        o = q.check_batch_volume(spark, lake, "hris", file="hris_delivery.csv")
        assert o.passed == passed and (passed or o.severity == severity), (n, o)
        purge_batch(spark, lake, "hris", r["batch_id"])


@pytest.mark.slow
def test_harness_end_to_end(tmp_path):
    spark, root = get_spark("t"), tmp_path / "chaos"
    build_baseline(root)
    for name in ("missing_column", "null_spike"):
        r = run_scenario(spark, root, SCENARIOS[name])
        assert r["actual"] == "contained" and r["recovered"] is True