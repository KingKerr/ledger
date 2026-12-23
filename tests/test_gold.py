import pandas as pd
import pytest

from ledger.bronze import ingest_file
from ledger.generator import generate
from ledger.gold import build_gold
from ledger.silver import build_silver
from ledger.spark import get_spark


@pytest.fixture(scope="module")
def gold(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("gold")
    spark, lake = get_spark("t"), tmp / "lake"
    generate(tmp, seed=5, n_initial=300, monthly_hires=8)
    for src, rel in (("hris", "hris/events.csv"), ("comp", "comp/comp_events.csv"),
                     ("ats", "ats/applications.csv")):
        assert ingest_file(spark, src, tmp / "raw" / rel, lake)["rows_quarantined"] == 0
    build_silver(spark, lake)
    build_gold(spark, lake)
    m = spark.read.format("delta").load(str(lake / "gold/metrics_monthly")).toPandas()
    m["month_end"] = pd.to_datetime(m["month_end"])
    return tmp, m, spark, lake


def _series(m, metric, version, basis="latest", dept="ALL"):
    s = m[(m.metric == metric) & (m.metric_version == version)
          & (m.basis == basis) & (m.dept == dept)]
    return s.set_index("month_end").sort_index()


def test_headcount_reconciles_to_truth(gold):
    tmp, m, *_ = gold
    t = pd.read_csv(tmp / "truth/headcount_monthly.csv", parse_dates=["month_end"])
    t = t.set_index("month_end").sort_index()
    v2 = _series(m, "headcount", 2).value.reindex(t.index)
    v1 = _series(m, "headcount", 1).value.reindex(t.index)
    assert v2.tolist() == t.employees.astype(float).tolist()
    assert v1.tolist() == (t.employees + t.contractors).astype(float).tolist()


def test_dept_slices_sum_to_total(gold):
    _, m, *_ = gold
    d = m[(m.metric == "headcount") & (m.metric_version == 2) & (m.basis == "latest")]
    total = d[d.dept == "ALL"].set_index("month_end").value.sort_index()
    parts = d[d.dept != "ALL"].groupby("month_end").value.sum().reindex(total.index)
    assert parts.tolist() == total.tolist()


def test_as_reported_never_below_latest(gold):
    _, m, *_ = gold
    late = _series(m, "headcount", 2, "latest").value
    rep = _series(m, "headcount", 2, "as_reported").value.reindex(late.index)
    assert (rep.values >= late.values).all()


def test_attrition_numerator_matches_raw_terminations(gold):
    tmp, m, *_ = gold
    h = pd.read_csv(tmp / "raw/hris/events.csv")
    wt = h[h.event_type == "HIRE"][["emp_id", "worker_type"]]
    t = (h[h.event_type == "TERMINATION"]
         .drop_duplicates(["emp_id", "effective_date"])[["emp_id", "effective_date"]]
         .merge(wt, on="emp_id"))
    t = t[t.worker_type == "employee"].copy()
    t["month_end"] = pd.to_datetime(t.effective_date) + pd.offsets.MonthEnd(0)
    expected = t.groupby("month_end").size()
    got = _series(m, "attrition_rate", 2).numerator
    expected = expected[expected.index >= got.index.min()].reindex(got.index).fillna(0)
    assert got.tolist() == expected.astype(float).tolist()


def test_attrition_rate_bounds_and_versions_differ(gold):
    _, m, *_ = gold
    v1, v2 = _series(m, "attrition_rate", 1).value, _series(m, "attrition_rate", 2).value
    assert v1.dropna().between(0, 1).all() and v2.dropna().between(0, 1).all()
    assert not v1.equals(v2)


def test_time_to_hire_ranges(gold):
    _, m, *_ = gold
    offer, start = _series(m, "time_to_hire_days", 1).value, _series(m, "time_to_hire_days", 2).value
    assert offer.between(5, 85).all() and start.between(25, 90).all()
    assert start.mean() > offer.mean()


def test_definitions_table(gold):
    *_, spark, lake = gold
    d = spark.read.format("delta").load(str(lake / "gold/metric_definitions"))
    assert d.count() == 6 and d.where("is_current").count() == 3