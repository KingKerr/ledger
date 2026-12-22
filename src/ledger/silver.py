from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

FAR = "9999-12-31"


def _p(lake: Path, layer: str, name: str) -> str:
    return str(Path(lake) / layer / name)


def _read(spark: SparkSession, lake: Path, layer: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(_p(lake, layer, name))


def _save(df: DataFrame, lake: Path, name: str) -> int:
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .save(_p(lake, "silver", name)))
    return df.sparkSession.read.format("delta").load(_p(lake, "silver", name)).count()


def build_history(ev: DataFrame, attrs: list[str]) -> DataFrame:
    """ev columns: emp_id, event_id, eff, rec, plus nullable attribute columns."""
    we = Window.partitionBy("emp_id").orderBy("k")
    epochs = (ev.select("emp_id", F.col("rec").alias("k")).distinct()
                .withColumn("recorded_to",
                            F.coalesce(F.lead("k").over(we), F.lit(FAR).cast("date"))))
    j = ev.join(epochs, "emp_id").where(F.col("rec") <= F.col("k"))

    wk = (Window.partitionBy("emp_id", "k").orderBy("eff", "rec", "event_id")
          .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    for a in attrs:
        j = j.withColumn(a, F.last(a, ignorenulls=True).over(wk))

    wl = Window.partitionBy("emp_id", "k", "eff").orderBy(F.col("rec").desc(),
                                                          F.col("event_id").desc())
    j = j.withColumn("_rn", F.row_number().over(wl)).where("_rn = 1")

    wv = Window.partitionBy("emp_id", "k").orderBy("eff")
    j = j.withColumn("valid_to",
                     F.coalesce(F.lead("eff").over(wv), F.lit(FAR).cast("date")))
    return j.select("emp_id", F.col("eff").alias("valid_from"), "valid_to",
                    F.col("k").alias("recorded_from"), "recorded_to", *attrs)


def clean_hris(spark: SparkSession, lake: Path) -> DataFrame:
    b = _read(spark, lake, "bronze", "hris")
    d = b.select(
        "event_id", "emp_id", "event_type",
        F.to_date("effective_date").alias("eff"), F.to_date("recorded_date").alias("rec"),
        "dept", F.col("level").cast("int").alias("level"), "worker_type", "country")
    w = Window.partitionBy("emp_id", "event_type", "eff").orderBy("rec", "event_id")
    d = d.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return d.withColumn(
        "status",
        F.when(F.col("event_type") == "HIRE", "active")
         .when(F.col("event_type") == "TERMINATION", "terminated"))


def clean_comp(spark: SparkSession, lake: Path, hires: DataFrame):
    b = _read(spark, lake, "bronze", "comp")
    c = b.select(
        "event_id", "emp_id", "event_type",
        F.to_date("effective_date").alias("eff"), F.to_date("recorded_date").alias("rec"),
        F.col("salary").cast("double").alias("salary"), "corrects_event_id")
    known = hires.select("emp_id").distinct().withColumn("_known", F.lit(True))
    c = c.join(known, "emp_id", "left")
    orphans = c.where(F.col("_known").isNull()).select(
        "event_id", "emp_id", "event_type", F.col("rec").alias("recorded_date"),
        F.lit("orphan_employee").alias("reason"))
    c = c.where(F.col("_known").isNotNull()).drop("_known")

    base = c.where("event_type != 'CORRECTION'")
    w = Window.partitionBy("emp_id", "event_type", "eff").orderBy("rec", "event_id")
    base = base.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

    corr = (c.where("event_type = 'CORRECTION'")
             .withColumn("target", F.regexp_replace("corrects_event_id", "-R$", "")))
    orig = base.select(F.col("event_id").alias("target"),
                       F.col("eff").alias("o_eff"), F.col("rec").alias("o_rec"))
    corr = corr.join(orig, "target", "left")
    missing = corr.where(F.col("o_eff").isNull()).select(
        "event_id", "emp_id", "event_type", F.col("rec").alias("recorded_date"),
        F.lit("correction_target_missing").alias("reason"))
    corr_ok = corr.where(F.col("o_eff").isNotNull()).select(
        "event_id", "emp_id", "event_type", F.col("o_eff").alias("eff"),
        F.greatest("rec", "o_rec").alias("rec"), "salary")

    events = base.select("event_id", "emp_id", "event_type", "eff", "rec", "salary") \
                 .unionByName(corr_ok)
    return events, orphans.unionByName(missing)


def build_employment_history(spark: SparkSession, lake: Path) -> int:
    hist = build_history(clean_hris(spark, lake),
                         ["dept", "level", "worker_type", "country", "status"])
    return _save(hist, lake, "employment_history")


def build_comp_history(spark: SparkSession, lake: Path) -> dict:
    hires = clean_hris(spark, lake).where("event_type = 'HIRE'")
    events, rejects = clean_comp(spark, lake, hires)
    return {"comp_history_rows": _save(build_history(events, ["salary"]), lake, "comp_history"),
            "comp_rejects": _save(rejects, lake, "rejects_comp")}


def build_silver(spark: SparkSession, lake: Path) -> dict:
    return {"employment_history_rows": build_employment_history(spark, lake),
            **build_comp_history(spark, lake)}


def as_of(history: DataFrame, valid: str, known: str) -> DataFrame:
    v, k = F.to_date(F.lit(valid)), F.to_date(F.lit(known))
    return history.where((F.col("valid_from") <= v) & (v < F.col("valid_to"))
                         & (F.col("recorded_from") <= k) & (k < F.col("recorded_to")))


def _headcount(df: DataFrame, include_contractors: bool) -> int:
    df = df.where(F.col("status") == "active")
    if not include_contractors:
        df = df.where(F.col("worker_type") == "employee")
    return df.select("emp_id").distinct().count()


def headcount_as_of(spark, lake, valid: str, known: str, include_contractors=False) -> int:
    h = _read(spark, lake, "silver", "employment_history")
    return _headcount(as_of(h, valid, known), include_contractors)


def restatement(spark, lake, valid: str, known_a: str, known_b: str) -> dict:
    h = _read(spark, lake, "silver", "employment_history")
    a, b = as_of(h, valid, known_a), as_of(h, valid, known_b)

    def tag(df, s):
        return df.select("emp_id", *[F.col(c).alias(f"{c}_{s}")
                                     for c in ("level", "status", "worker_type")])

    j = tag(a, "a").join(tag(b, "b"), "emp_id", "full_outer")
    diff = (~F.col("level_a").eqNullSafe(F.col("level_b"))) \
        | (~F.col("status_a").eqNullSafe(F.col("status_b"))) \
        | (~F.col("worker_type_a").eqNullSafe(F.col("worker_type_b")))
    return {"valid": valid, "known_a": known_a, "known_b": known_b,
            "headcount_a": _headcount(a, False), "headcount_b": _headcount(b, False),
            "employees_changed": j.where(diff).count()}