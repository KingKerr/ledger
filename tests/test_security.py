import shutil

import pandas as pd
import pytest
from delta import DeltaTable

from ledger.secure import (AccessDenied, Principal, SecureAccess, load_policy,
                           suppress_small_cells)


@pytest.fixture
def sec(env, tmp_path, monkeypatch):
    spark, lake, _ = env
    dst = tmp_path / "lake"
    shutil.copytree(lake, dst)
    monkeypatch.setenv("LEDGER_PII_SALT", "test-salt")
    return SecureAccess(spark, dst), spark, dst


ANALYST = Principal("ana", "analyst")


def test_analyst_employees_masked_and_k_anonymous(sec):
    sa, *_ = sec
    df = sa.read(ANALYST, "employees")
    assert "full_name" not in df.columns
    assert not df["emp_id"].str.startswith("EMP").any() and df["emp_id"].is_unique
    assert df.groupby(["dept", "level"]).size().min() >= 5
    assert set(sa.read(ANALYST, "employees")["emp_id"]) == set(df["emp_id"])


def test_analyst_compensation_is_banded(sec):
    sa, *_ = sec
    df = sa.read(ANALYST, "compensation")
    assert list(df.columns) == ["emp_id", "dept", "level", "salary"]
    assert df["salary"].str.match(r"^\d+-\d+$").all()


def test_hrbp_sees_only_own_departments_with_clear_data(sec):
    sa, *_ = sec
    p = Principal("hana", "hrbp", ("Sales",))
    emp, comp = sa.read(p, "employees"), sa.read(p, "compensation")
    assert set(emp["dept"]) == {"Sales"} and emp["full_name"].notna().all()
    assert pd.api.types.is_numeric_dtype(comp["salary"])
    assert sa.read(Principal("nodept", "hrbp"), "employees").empty


def test_denials_by_role(sec):
    sa, *_ = sec
    with pytest.raises(AccessDenied):
        sa.read(Principal("rex", "recruiter"), "compensation")
    with pytest.raises(AccessDenied):
        sa.read(Principal("hana", "hrbp", ("Sales",)), "candidates")
    with pytest.raises(AccessDenied):
        sa.read(Principal("z", "intern"), "metrics")


def test_recruiter_candidates_hash_hired_ids(sec):
    sa, *_ = sec
    df = sa.read(Principal("rex", "recruiter"), "candidates")
    hired = df[df["hired_emp_id"].notna()]
    assert len(hired) > 0 and not hired["hired_emp_id"].str.startswith("EMP").any()
    assert df["candidate_email"].str.contains("@").all()


def test_filters_only_on_clear_columns(sec):
    sa, *_ = sec
    with pytest.raises(AccessDenied):
        sa.read(ANALYST, "employees", where={"emp_id": "EMP00001"})
    with pytest.raises(AccessDenied):
        sa.read(ANALYST, "compensation", where={"salary": "100000-124999"})
    assert set(sa.read(ANALYST, "employees", where={"dept": "Sales"})["dept"]) <= {"Sales"}


def test_invalid_date_is_denied_not_executed(sec):
    sa, *_ = sec
    with pytest.raises(AccessDenied):
        sa.read(ANALYST, "employees", valid="2026-01-01' OR 1=1 --")


def test_row_cap_enforced(sec):
    sa, spark, lake = sec
    pol = load_policy()
    pol["roles"]["analyst"]["max_rows"] = 5
    assert len(SecureAccess(spark, lake, policy=pol).read(ANALYST, "employees", limit=500)) == 5


def test_suppression_adds_complementary_cell(env):
    spark, *_ = env
    rows = [("2026-01-31", "headcount", 2, "latest", d, v, None, None)
            for d, v in (("A", 3.0), ("B", 50.0), ("C", 60.0), ("ALL", 113.0))]
    schema = ("month_end string, metric string, metric_version int, basis string, dept string, "
              "value double, numerator double, denominator double")
    out = suppress_small_cells(spark.createDataFrame(rows, schema), 5).toPandas().set_index("dept")
    assert out.loc["A", "suppressed"] and out.loc["B", "suppressed"]
    assert not out.loc["C", "suppressed"] and not out.loc["ALL", "suppressed"]
    assert pd.isna(out.loc["A", "value"]) and pd.isna(out.loc["B", "value"])


def test_metrics_never_leave_exactly_one_suppressed_cell(sec):
    sa, spark, lake = sec
    pol = load_policy()
    pol["k_threshold"] = 40
    df = SecureAccess(spark, lake, policy=pol).read(
        ANALYST, "metrics",
        where={"metric": "headcount", "metric_version": 2, "basis": "latest"})
    assert "numerator" not in df.columns and df["suppressed"].any()
    per_month = df[(df["dept"] != "ALL") & df["suppressed"]].groupby("month_end").size()
    assert (per_month != 1).all()
    assert df.loc[df["suppressed"], "value"].isna().all()


def test_admin_sees_numerators(sec):
    sa, *_ = sec
    df = sa.read(Principal("root", "admin"), "metrics", where={"metric": "attrition_rate"})
    assert {"numerator", "denominator"} <= set(df.columns)


def test_audit_chain_verifies_then_detects_tampering(sec):
    sa, spark, lake = sec
    sa.read(ANALYST, "employees")
    with pytest.raises(AccessDenied):
        sa.read(Principal("rex", "recruiter"), "compensation")
    assert sa.verify_audit() == {"rows": 2, "ok": True, "first_bad_seq": None}
    DeltaTable.forPath(spark, str(lake / "ops/audit_log")).update(
        "seq = 1", {"outcome": "'allowed'"})
    assert sa.verify_audit()["ok"] is False


def test_audit_chain_detects_deleted_entry(sec):
    sa, spark, lake = sec
    for _ in range(3):
        sa.read(ANALYST, "employees")
    DeltaTable.forPath(spark, str(lake / "ops/audit_log")).delete("seq = 1")
    assert sa.verify_audit()["first_bad_seq"] == 1