from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from ledger.contract import load_contract
from ledger.gold import _points, headcount_frame, month_ends
from ledger.silver import _read

START, END = date(2024, 1, 1), date(2026, 11, 30)


@dataclass
class Outcome:
    name: str
    passed: bool
    severity: str = "ERROR"
    metadata: dict = field(default_factory=dict)


def check_quarantine_rate(spark, lake, source, warn=0.01, error=0.05) -> Outcome:
    good = _read(spark, lake, "bronze", source).count()
    bad = _read(spark, lake, "quarantine", source).count()
    rate = bad / (good + bad) if good + bad else 0.0
    return Outcome(f"{source}_quarantine_rate", rate <= warn,
                   "ERROR" if rate > error else "WARN",
                   {"rows_valid": good, "rows_quarantined": bad, "rate": round(rate, 4)})


def check_freshness(spark, lake, source, now: datetime | None = None) -> Outcome:
    limit = load_contract(source).freshness_hours
    latest = _read(spark, lake, "bronze", source).agg(F.max("_ingested_at")).collect()[0][0]
    lag = ((now or datetime.now()) - latest).total_seconds() / 3600 if latest else 1e9
    return Outcome(f"{source}_freshness", lag <= limit, "WARN",
                   {"lag_hours": round(lag, 1), "threshold_hours": limit})


def check_unique_keys(spark, lake, table) -> Outcome:
    df = _read(spark, lake, "silver", table)
    dups = (df.groupBy("emp_id", "valid_from", "recorded_from").count()
              .where("count > 1").count())
    return Outcome(f"{table}_unique_keys", dups == 0, "ERROR", {"duplicate_keys": dups})


def check_interval_integrity(spark, lake, table) -> Outcome:
    df = _read(spark, lake, "silver", table)
    ranges = df.where((F.col("valid_from") >= F.col("valid_to"))
                      | (F.col("recorded_from") >= F.col("recorded_to"))).count()
    w = Window.partitionBy("emp_id", "recorded_from").orderBy("valid_from")
    segs = (df.withColumn("nxt", F.lead("valid_from").over(w))
              .where(F.col("nxt").isNotNull() & (F.col("nxt") != F.col("valid_to"))).count())
    we = Window.partitionBy("emp_id").orderBy("recorded_from")
    epochs = (df.select("emp_id", "recorded_from", "recorded_to").distinct()
                .withColumn("nxt", F.lead("recorded_from").over(we))
                .where(F.col("nxt").isNotNull() & (F.col("nxt") != F.col("recorded_to"))).count())
    return Outcome(f"{table}_interval_integrity", ranges + segs + epochs == 0, "ERROR",
                   {"bad_ranges": ranges, "valid_time_gaps_or_overlaps": segs,
                    "knowledge_epoch_gaps": epochs})


def check_headcount_reconciliation(spark, lake, start=START, end=END) -> Outcome:
    h = _read(spark, lake, "silver", "employment_history")
    got = (headcount_frame(_points(spark, h, start, end), False)
           .where("basis = 'latest' AND dept = 'ALL'").select("month_end", "value").toPandas())
    got["month_end"] = pd.to_datetime(got["month_end"])
    b = (_read(spark, lake, "bronze", "hris")
         .select("emp_id", "event_type", F.to_date("effective_date").alias("eff"), "worker_type")
         .toPandas())
    b["eff"] = pd.to_datetime(b["eff"])
    hires = (b[b.event_type == "HIRE"].sort_values("eff").drop_duplicates("emp_id")
             [["emp_id", "eff", "worker_type"]])
    terms = (b[b.event_type == "TERMINATION"].sort_values("eff").drop_duplicates("emp_id")
             [["emp_id", "eff"]].rename(columns={"eff": "term"}))
    e = hires.merge(terms, on="emp_id", how="left")
    e = e[e.worker_type == "employee"]
    rows = []
    for me in month_ends(start, end):
        t = pd.Timestamp(me)
        rows.append((t, int(((e.eff <= t) & (e.term.isna() | (e.term > t))).sum())))
    exp = pd.DataFrame(rows, columns=["month_end", "expected"])
    m = exp.merge(got, on="month_end", how="left").fillna({"value": -1})
    bad = m[m.expected != m.value]
    return Outcome("headcount_reconciles_to_source", bad.empty, "ERROR",
                   {"months_checked": len(m), "mismatched_months": len(bad),
                    "first_mismatches": str(bad.head(3).astype(str).to_dict("records"))})


def check_comp_referential_integrity(spark, lake) -> Outcome:
    c = _read(spark, lake, "silver", "comp_history").select("emp_id").distinct()
    e = _read(spark, lake, "silver", "employment_history").select("emp_id").distinct()
    n = c.join(e, "emp_id", "left_anti").count()
    return Outcome("comp_history_employees_exist", n == 0, "ERROR", {"orphan_employees": n})


def check_ats_referential_integrity(spark, lake) -> Outcome:
    a = (_read(spark, lake, "bronze", "ats").where("status = 'hired'")
         .select("hired_emp_id").distinct())
    h = (_read(spark, lake, "bronze", "hris").where("event_type = 'HIRE'")
         .select(F.col("emp_id").alias("hired_emp_id")).distinct())
    n = a.join(h, "hired_emp_id", "left_anti").count()
    return Outcome("ats_hired_employees_exist", n == 0, "ERROR", {"missing_hires": n})


def _gold(spark, lake):
    return _read(spark, lake, "gold", "metrics_monthly")


def check_dept_sums(spark, lake) -> Outcome:
    g = (_gold(spark, lake).where("metric = 'headcount'")
         .groupBy("month_end", "metric_version", "basis")
         .agg(F.sum(F.when(F.col("dept") == "ALL", F.col("value"))).alias("total"),
              F.sum(F.when(F.col("dept") != "ALL", F.col("value"))).alias("parts")))
    n = g.where(F.col("total") != F.col("parts")).count()
    return Outcome("gold_dept_slices_sum_to_total", n == 0, "ERROR", {"mismatches": n})


def check_attrition_bounds(spark, lake) -> Outcome:
    n = (_gold(spark, lake).where("metric = 'attrition_rate' AND dept = 'ALL'")
         .where("value IS NOT NULL AND (value < 0 OR value > 1)").count())
    return Outcome("gold_attrition_in_bounds", n == 0, "ERROR", {"out_of_bounds": n})


def check_reported_vs_latest(spark, lake) -> Outcome:
    m = _gold(spark, lake).where("metric = 'headcount' AND dept = 'ALL'")
    a = (m.where("basis = 'latest'")
         .select("month_end", "metric_version", F.col("value").alias("latest")))
    b = (m.where("basis = 'as_reported'")
         .select("month_end", "metric_version", F.col("value").alias("reported")))
    n = a.join(b, ["month_end", "metric_version"]).where(F.col("reported") < F.col("latest")).count()
    return Outcome("gold_reported_not_below_latest", n == 0, "WARN", {"months_violating": n})


def run_all(spark: SparkSession, lake: Path) -> list[Outcome]:
    out: list[Outcome] = []
    for s in ("hris", "comp", "ats"):
        out += [check_quarantine_rate(spark, lake, s), check_freshness(spark, lake, s)]
    for t in ("employment_history", "comp_history"):
        out += [check_unique_keys(spark, lake, t), check_interval_integrity(spark, lake, t)]
    out += [check_headcount_reconciliation(spark, lake),
            check_comp_referential_integrity(spark, lake),
            check_ats_referential_integrity(spark, lake),
            check_dept_sums(spark, lake), check_attrition_bounds(spark, lake),
            check_reported_vs_latest(spark, lake)]
    return out