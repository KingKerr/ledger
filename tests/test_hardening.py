import shutil

import pandas as pd
import pytest

from ledger.secure import (AccessDenied, Principal, SecureAccess, load_policy,
                           restrict_dept_slices, suppress_small_cells)

SCHEMA = ("month_end string, metric string, metric_version int, basis string, dept string, "
          "value double, numerator double, denominator double")


@pytest.fixture
def hsec(env, tmp_path, monkeypatch):
    spark, lake, _ = env
    dst = tmp_path / "lake"
    shutil.copytree(lake, dst)
    monkeypatch.setenv("LEDGER_PII_SALT", "test-salt")
    return SecureAccess(spark, dst), spark, dst


def test_salt_is_required(env, tmp_path, monkeypatch):
    spark, lake, _ = env
    dst = tmp_path / "lake"
    shutil.copytree(lake, dst)
    monkeypatch.delenv("LEDGER_PII_SALT", raising=False)
    monkeypatch.delenv("LEDGER_ALLOW_DEV_SALT", raising=False)
    with pytest.raises(RuntimeError):
        SecureAccess(spark, dst).read("ana", "employees")


def test_role_spoofing_and_unknown_users_denied(hsec):
    sa, *_ = hsec
    with pytest.raises(AccessDenied):
        sa.read(Principal("ana", "admin"), "compensation")
    with pytest.raises(AccessDenied):
        sa.read("nobody", "employees")


def test_time_travel_only_for_privileged_roles(hsec):
    sa, *_ = hsec
    with pytest.raises(AccessDenied):
        sa.read("ana", "employees", valid="2025-06-30")
    sa.read("hana", "employees", valid="2025-06-30")


def test_daily_budget_blocks_repeat_queries(hsec):
    sa, spark, lake = hsec
    pol = load_policy()
    pol["roles"]["analyst"]["daily_row_budget"] = 10
    s2 = SecureAccess(spark, lake, policy=pol)
    s2.read("ana", "employees", limit=6)
    s2.read("ana", "employees", limit=6)
    with pytest.raises(AccessDenied):
        s2.read("ana", "employees", limit=6)


def test_pseudonyms_do_not_link_across_datasets(hsec):
    sa, *_ = hsec
    e, c = sa.read("ana", "employees"), sa.read("ana", "compensation")
    assert not (set(e["emp_id"]) & set(c["emp_id"]))


def test_small_event_counts_suppressed_with_complement(env):
    spark, *_ = env
    rows = [("2026-01-31", "attrition_rate", 2, "latest", d, v, n, p) for d, v, n, p in (
        ("A", 0.02, 2.0, 100.0), ("B", 0.0, 0.0, 90.0),
        ("C", 0.0875, 7.0, 80.0), ("ALL", 0.03, 9.0, 270.0))]
    df = spark.createDataFrame(rows, SCHEMA)
    out = suppress_small_cells(df, 5).toPandas().set_index("dept")
    assert out.loc["A", "suppressed"] and out.loc["C", "suppressed"]
    assert not out.loc["B", "suppressed"] and not out.loc["ALL", "suppressed"]
    assert pd.isna(out.loc["A", "value"])
    off = suppress_small_cells(df, 5, event_counts=False).toPandas()
    assert not off["suppressed"].any()


def test_dept_slices_limited_to_current_version_and_latest_basis(env):
    spark, *_ = env
    rows = [("2026-01-31", "headcount", v, b, d, 10.0, None, None)
            for v in (1, 2) for b in ("latest", "as_reported") for d in ("Sales", "ALL")]
    out = restrict_dept_slices(spark.createDataFrame(rows, SCHEMA)).toPandas()
    sales = out[out["dept"] == "Sales"]
    assert set(sales["metric_version"]) == {2} and set(sales["basis"]) == {"latest"}
    assert len(out[out["dept"] == "ALL"]) == 4