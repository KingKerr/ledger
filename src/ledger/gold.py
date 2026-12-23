from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ledger.silver import _read, clean_hris

METRICS_FILE = Path(__file__).resolve().parents[2] / "metrics" / "metrics.yaml"
LATEST = date(9999, 12, 30)
REPORT_LAG_DAYS = 5


def load_definitions() -> dict:
    return yaml.safe_load(METRICS_FILE.read_text())


def month_ends(start: date, end: date) -> list[date]:
    out, y, m = [], start.year, start.month
    while True:
        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
        me = date(ny, nm, 1) - timedelta(days=1)
        if me > end:
            return out
        out.append(me)
        y, m = ny, nm


def _points(spark: SparkSession, h: DataFrame, start: date, end: date) -> DataFrame:
    rows = []
    for me in [start - timedelta(days=1), *month_ends(start, end)]:
        rows.append((me, "latest", LATEST))
        rows.append((me, "as_reported", me + timedelta(days=REPORT_LAG_DAYS)))
    pts = spark.createDataFrame(rows, "month_end date, basis string, known date")
    cond = ((h.valid_from <= pts.month_end) & (pts.month_end < h.valid_to)
            & (h.recorded_from <= pts.known) & (pts.known < h.recorded_to))
    return h.join(F.broadcast(pts), cond)


def _with_all(df: DataFrame, keys: list[str], agg) -> DataFrame:
    by_dept = df.groupBy(*keys, "dept").agg(agg)
    overall = df.groupBy(*keys).agg(agg).withColumn("dept", F.lit("ALL"))
    return by_dept.unionByName(overall)


def headcount_frame(at: DataFrame, include_contractors: bool) -> DataFrame:
    a = at.where("status = 'active'")
    if not include_contractors:
        a = a.where("worker_type = 'employee'")
    return _with_all(a, ["month_end", "basis"], F.count("emp_id").cast("double").alias("value"))


def attrition_frame(at: DataFrame, hc_emp: DataFrame, denominator: str) -> DataFrame:
    prev = F.last_day(F.add_months(F.col("month_end"), -1))
    t = (at.where("status = 'terminated' AND worker_type = 'employee'")
           .where((F.col("valid_from") > prev) & (F.col("valid_from") <= F.col("month_end"))))
    terms = _with_all(t, ["month_end", "basis"], F.count("emp_id").cast("double").alias("terms"))
    keys = ["month_end", "basis", "dept"]
    start = hc_emp.select(F.last_day(F.add_months("month_end", 1)).alias("month_end"),
                          "basis", "dept", F.col("value").alias("hc_start"))
    end = hc_emp.select(*keys, F.col("value").alias("hc_end"))
    j = (end.join(terms, keys, "left").join(start, keys, "left")
            .fillna(0.0, ["terms", "hc_start"]))
    denom = F.col("hc_end") if denominator == "end" else (F.col("hc_start") + F.col("hc_end")) / 2
    return (j.withColumn("denominator", denom)
             .withColumn("value", F.when(F.col("denominator") > 0,
                                         F.col("terms") / F.col("denominator")))
             .withColumn("numerator", F.col("terms")))


def time_to_hire_frame(spark: SparkSession, lake: Path, end_event: str) -> DataFrame:
    ats = (_read(spark, lake, "bronze", "ats").where("status = 'hired'")
           .dropDuplicates(["app_id"])
           .select("hired_emp_id", F.to_date("applied_date").alias("applied"),
                   F.to_date("offer_date").alias("offer")))
    hires = (clean_hris(spark, lake).where("event_type = 'HIRE'")
             .select("emp_id", F.col("eff").alias("start")))
    j = ats.join(hires, ats.hired_emp_id == hires.emp_id)
    stop = F.col("offer") if end_event == "offer" else F.col("start")
    j = j.withColumn("days", F.datediff(stop, F.col("applied")).cast("double"))
    g = (j.groupBy(F.last_day("start").alias("month_end"))
           .agg(F.sum("days").alias("numerator"), F.count("days").cast("double").alias("denominator")))
    return (g.withColumn("value", F.col("numerator") / F.col("denominator"))
             .withColumn("basis", F.lit("latest")).withColumn("dept", F.lit("ALL")))


def _shape(df: DataFrame, metric: str, version: int) -> DataFrame:
    for c in ("numerator", "denominator"):
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("double"))
    return df.select("month_end", F.lit(metric).alias("metric"),
                     F.lit(int(version)).alias("metric_version"), "basis", "dept",
                     F.col("value").cast("double"), "numerator", "denominator")


def _save(df: DataFrame, lake: Path, name: str) -> int:
    path = str(Path(lake) / "gold" / name)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    return df.sparkSession.read.format("delta").load(path).count()


def build_gold(spark: SparkSession, lake: Path, start: date = date(2024, 1, 1),
               end: date = date(2026, 11, 30)) -> dict:
    defs = load_definitions()
    h = _read(spark, lake, "silver", "employment_history")
    at = _points(spark, h, start, end).cache()
    parts = []

    for v, d in defs["headcount"]["versions"].items():
        parts.append(_shape(headcount_frame(at, d["include_contractors"]), "headcount", v))

    hc_emp = headcount_frame(at, False)
    for v, d in defs["attrition_rate"]["versions"].items():
        a = attrition_frame(at, hc_emp, d["denominator"])
        parts.append(_shape(a, "attrition_rate", v))

    for v, d in defs["time_to_hire_days"]["versions"].items():
        parts.append(_shape(time_to_hire_frame(spark, lake, d["end_event"]), "time_to_hire_days", v))

    metrics = parts[0]
    for p in parts[1:]:
        metrics = metrics.unionByName(p)
    metrics = metrics.where(F.col("month_end") >= F.lit(start).cast("date"))

    def_rows = [(m, int(v), int(v) == int(spec["current_version"]), d["description"],
                 json.dumps({k: x for k, x in d.items() if k != "description"}))
                for m, spec in defs.items() for v, d in spec["versions"].items()]
    definitions = spark.createDataFrame(
        def_rows, "metric string, version int, is_current boolean, description string, params string")

    out = {"metrics_monthly_rows": _save(metrics, lake, "metrics_monthly"),
           "metric_definitions_rows": _save(definitions, lake, "metric_definitions")}
    at.unpersist()
    return out