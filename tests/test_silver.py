import pandas as pd

from ledger.bronze import ingest_file
from ledger.generator import generate
from ledger.silver import (as_of, build_silver, headcount_as_of, restatement, _read)
from ledger.spark import get_spark

H_HDR = "event_id,emp_id,event_type,effective_date,recorded_date,full_name,dept,level,worker_type,country\n"
HRIS = H_HDR + "\n".join([
    "E1,EMP00001,HIRE,2026-01-05,2026-01-05,Ann Lee,Engineering,3,employee,US",
    "E2,EMP00001,PROMOTION,2026-03-15,2026-06-20,,,4,,",
    "E3,EMP00002,HIRE,2026-01-05,2026-01-05,Bo Chen,Sales,2,employee,US",
    "E3-R,EMP00002,HIRE,2026-01-05,2026-01-05,Bo Chen,Sales,2,employee,US",
    "E4,EMP00002,TERMINATION,2026-04-30,2026-06-15,,,,,",
    "E5,EMP00003,HIRE,2026-02-01,2026-02-01,Cy Diaz,Legal,3,contractor,UK",
]) + "\n"
C_HDR = "event_id,emp_id,event_type,effective_date,recorded_date,salary,corrects_event_id\n"
COMP = C_HDR + "\n".join([
    "E101,EMP00001,HIRE,2026-01-05,2026-01-05,100000,",
    "E102,EMP00001,MERIT,2026-03-15,2026-03-16,103000,",
    "E102-C,EMP00001,CORRECTION,2026-03-15,2026-05-01,105000,E102",
    "ORPH001,EMP90001,HIRE,2026-02-01,2026-02-01,90000,",
]) + "\n"


def _lake(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    for src, txt in (("hris", HRIS), ("comp", COMP)):
        f = tmp_path / f"{src}.csv"
        f.write_text(txt)
        ingest_file(spark, src, f, lake)
    build_silver(spark, lake)
    return spark, lake


def _level(spark, lake, valid, known, emp="EMP00001"):
    h = _read(spark, lake, "silver", "employment_history")
    return as_of(h, valid, known).where(f"emp_id = '{emp}'").collect()


def test_backdated_promotion_restates_only_after_recorded(tmp_path):
    spark, lake = _lake(tmp_path)
    assert _level(spark, lake, "2026-04-01", "2026-05-01")[0]["level"] == 3
    assert _level(spark, lake, "2026-04-01", "2026-07-01")[0]["level"] == 4


def test_late_termination_and_contractors(tmp_path):
    spark, lake = _lake(tmp_path)
    assert headcount_as_of(spark, lake, "2026-05-31", "2026-06-01") == 2
    assert headcount_as_of(spark, lake, "2026-05-31", "2026-06-30") == 1
    assert headcount_as_of(spark, lake, "2026-05-31", "2026-06-01", True) == 3
    r = restatement(spark, lake, "2026-05-31", "2026-06-01", "2026-06-30")
    assert r["headcount_a"] - r["headcount_b"] == 1 and r["employees_changed"] == 2


def test_duplicate_collapsed(tmp_path):
    spark, lake = _lake(tmp_path)
    assert len(_level(spark, lake, "2026-01-10", "2026-12-31", "EMP00002")) == 1


def test_correction_and_orphan(tmp_path):
    spark, lake = _lake(tmp_path)
    c = _read(spark, lake, "silver", "comp_history")
    sal = lambda k: as_of(c, "2026-04-01", k).where("emp_id = 'EMP00001'").collect()[0]["salary"]
    assert sal("2026-04-01") == 103000 and sal("2026-05-02") == 105000
    rej = _read(spark, lake, "silver", "rejects_comp").collect()
    assert [(r["emp_id"], r["reason"]) for r in rej] == [("EMP90001", "orphan_employee")]


def test_reconciles_to_ground_truth(tmp_path):
    spark, lake = get_spark("t"), tmp_path / "lake"
    generate(tmp_path, seed=5, n_initial=300, monthly_hires=8)
    for src, rel in (("hris", "hris/events.csv"), ("comp", "comp/comp_events.csv")):
        r = ingest_file(spark, src, tmp_path / "raw" / rel, lake)
        assert r["rows_quarantined"] == 0
    build_silver(spark, lake)
    truth = pd.read_csv(tmp_path / "truth/headcount_monthly.csv")
    for _, t in truth.iterrows():
        assert headcount_as_of(spark, lake, t["month_end"], "9999-12-30") == t["employees"]
        assert headcount_as_of(spark, lake, t["month_end"], "9999-12-30", True) \
            == t["employees"] + t["contractors"]
    rej = _read(spark, lake, "silver", "rejects_comp")
    assert rej.where("reason = 'orphan_employee'").count() == 20
    assert rej.where("reason = 'correction_target_missing'").count() == 0