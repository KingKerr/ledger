from __future__ import annotations

import hashlib
from pathlib import Path

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ledger.contract import Contract, load_contract

LOG_SCHEMA = ("batch_id string, source string, file string, status string, rows_in long, "
              "rows_valid long, rows_quarantined long, warnings string")


def _path(lake: Path, layer: str, name: str) -> str:
    return str(lake / layer / name)


def validate(df: DataFrame, c: Contract) -> DataFrame:
    checks = []
    for name, col in c.columns.items():
        x = F.col(name)
        if not col.nullable:
            checks.append(F.when(x.isNull(), F.lit(f"{name}:null")))
        if col.type == "int":
            checks.append(F.when(x.isNotNull() & x.cast("int").isNull(), F.lit(f"{name}:not_int")))
        if col.type == "double":
            checks.append(F.when(x.isNotNull() & x.cast("double").isNull(),
                                 F.lit(f"{name}:not_number")))
        if col.type == "date":
            checks.append(F.when(x.isNotNull() & F.to_date(x, "yyyy-MM-dd").isNull(),
                                 F.lit(f"{name}:bad_date")))
        if col.allowed:
            checks.append(F.when(x.isNotNull() & ~x.isin(col.allowed),
                                 F.lit(f"{name}:not_allowed")))
        if col.pattern:
            checks.append(F.when(x.isNotNull() & ~x.rlike(col.pattern),
                                 F.lit(f"{name}:bad_format")))
        if col.min is not None:
            checks.append(F.when(x.cast("double") < col.min, F.lit(f"{name}:below_min")))
        if col.max is not None:
            checks.append(F.when(x.cast("double") > col.max, F.lit(f"{name}:above_max")))
    for r in c.rules:
        checks.append(F.when(~F.expr(f"({r.expr})"), F.lit(f"rule:{r.name}")))
    reasons = F.filter(F.array(*checks), lambda r: r.isNotNull())
    return df.withColumn("_reasons", reasons)


def _write(spark: SparkSession, df: DataFrame, path: str, batch_id: str) -> None:
    if DeltaTable.isDeltaTable(spark, path):
        DeltaTable.forPath(spark, path).delete(f"_batch_id = '{batch_id}'")
    df.write.format("delta").mode("append").save(path)


def _log(spark, lake, batch_id, source, file, status, n_in=0, n_ok=0, n_bad=0, warnings=""):
    row = [(batch_id, source, file, status, n_in, n_ok, n_bad, warnings)]
    df = spark.createDataFrame(row, LOG_SCHEMA).withColumn("ingested_at", F.current_timestamp())
    df.write.format("delta").mode("append").save(_path(lake, "ops", "ingest_log"))
    return {"status": status, "rows_in": n_in, "rows_valid": n_ok,
            "rows_quarantined": n_bad, "warnings": warnings, "batch_id": batch_id}


def _already_ingested(spark, lake, batch_id) -> bool:
    p = _path(lake, "ops", "ingest_log")
    if not DeltaTable.isDeltaTable(spark, p):
        return False
    rows = (spark.read.format("delta").load(p).where(F.col("batch_id") == batch_id)
            .orderBy(F.col("ingested_at").desc()).limit(1).collect())
    return bool(rows) and rows[0]["status"] == "ingested"

def ingest_file(spark: SparkSession, source: str, path: Path, lake: Path, force: bool = False) -> dict:
    path = Path(path)
    c = load_contract(source)
    batch_id = hashlib.sha256(path.read_bytes()).hexdigest()[:16]
    if not force and _already_ingested(spark, lake, batch_id):
        return {"status": "skipped", "batch_id": batch_id, "rows_in": 0, "rows_valid": 0,
                "rows_quarantined": 0, "warnings": ""}

    raw = spark.read.option("header", True).option("inferSchema", False).csv(str(path))
    missing = sorted(set(c.columns) - set(raw.columns))
    extra = sorted(set(raw.columns) - set(c.columns))
    if missing:
        return _log(spark, lake, batch_id, source, path.name, "rejected",
                    warnings=f"missing_columns:{','.join(missing)}")
    warn = f"extra_columns:{','.join(extra)}" if extra else ""

    v = validate(raw.select(*c.columns), c).cache()
    meta = {"_batch_id": F.lit(batch_id), "_source_file": F.lit(path.name),
            "_ingested_at": F.current_timestamp()}
    good, bad = v.where(F.size("_reasons") == 0).drop("_reasons"), v.where(F.size("_reasons") > 0)
    bad = bad.withColumn("_reason", F.concat_ws(";", "_reasons")).drop("_reasons")
    for k, val in meta.items():
        good, bad = good.withColumn(k, val), bad.withColumn(k, val)

    n_ok, n_bad = good.count(), bad.count()
    _write(spark, good, _path(lake, "bronze", source), batch_id)
    _write(spark, bad, _path(lake, "quarantine", source), batch_id)
    v.unpersist()
    return _log(spark, lake, batch_id, source, path.name, "ingested", n_ok + n_bad, n_ok, n_bad, warn)


def ingest_pending(spark: SparkSession, source: str, landing: Path, lake: Path, months: list[str] | None = None, force: bool = False) -> list[dict]:
    files = sorted((Path(landing) / source).glob("*.csv"))
    if months:
        files = [f for f in files if any(f.stem.endswith(m) for m in months)]
    return [ingest_file(spark, source, f, lake, force=force) for f in files]


def purge_batch(spark: SparkSession, lake: Path, source: str, batch_id: str) -> dict:
    for layer in ("bronze", "quarantine"):
        p = _path(lake, layer, source)
        if DeltaTable.isDeltaTable(spark, p):
            DeltaTable.forPath(spark, p).delete(f"_batch_id = '{batch_id}'")
    return _log(spark, lake, batch_id, source, "", "purged")


def land_batches(raw_dir: Path, landing_dir: Path) -> dict[str, int]:
    import pandas as pd

    spec = {"hris": ("hris/events.csv", "recorded_date"),
            "comp": ("comp/comp_events.csv", "recorded_date"),
            "ats": ("ats/applications.csv", "applied_date")}
    counts = {}
    for source, (rel, col) in spec.items():
        df = pd.read_csv(Path(raw_dir) / "raw" / rel, dtype=str)
        dest = Path(landing_dir) / source
        dest.mkdir(parents=True, exist_ok=True)
        df["_m"] = df[col].str[:7]
        for m, g in df.groupby("_m"):
            g.drop(columns="_m").to_csv(dest / f"{source}_{m}.csv", index=False)
        counts[source] = df["_m"].nunique()
    return counts