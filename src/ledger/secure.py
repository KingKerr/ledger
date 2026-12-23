from __future__ import annotations

import hashlib
import json
import os
from copy import deepcopy
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import yaml
from delta import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ledger.gold import load_definitions
from ledger.silver import _read, as_of

POLICY_FILE = Path(__file__).resolve().parents[2] / "security" / "policies.yaml"
ACTIONS = {"clear", "hash", "redact", "band", "partial_email", "drop"}
ROW_RULES = {"all", "dept_scope", "dept_scope_or_all"}
DEFAULT_VALID, DEFAULT_KNOWN = "2026-11-30", "9999-12-30"
AUDIT_SCHEMA = ("seq long, ts string, user string, role string, dataset string, outcome string, "
                "rows_returned long, payload string, prev_hash string, row_hash string")


class AccessDenied(Exception):
    pass


@dataclass(frozen=True)
class Principal:
    user: str
    role: str
    depts: tuple = ()


def _employees(spark, lake, valid, known) -> DataFrame:
    h = as_of(_read(spark, lake, "silver", "employment_history"), valid, known)
    names = (_read(spark, lake, "bronze", "hris").where("event_type = 'HIRE'")
             .select("emp_id", "full_name").dropDuplicates(["emp_id"]))
    return (h.join(names, "emp_id", "left")
             .select("emp_id", "full_name", "dept", "level", "worker_type", "country", "status"))


def _compensation(spark, lake, valid, known) -> DataFrame:
    c = as_of(_read(spark, lake, "silver", "comp_history"), valid, known).select("emp_id", "salary")
    e = (as_of(_read(spark, lake, "silver", "employment_history"), valid, known)
         .select("emp_id", "dept", "level", "worker_type"))
    return c.join(e, "emp_id", "inner")


def _candidates(spark, lake, valid, known) -> DataFrame:
    return (_read(spark, lake, "bronze", "ats").dropDuplicates(["app_id"])
            .select("app_id", "req_id", "candidate_name", "candidate_email",
                    F.to_date("applied_date").alias("applied_date"), "status", "hired_emp_id"))


def _metrics(spark, lake, valid, known) -> DataFrame:
    return _read(spark, lake, "gold", "metrics_monthly")

def _metric_definitions(spark, lake, valid, known) -> DataFrame:
    return _read(spark, lake, "gold", "metric_definitions")


def _check_results(spark, lake, valid, known) -> DataFrame:
    return _read(spark, lake, "ops", "check_results")


def _ingest_log(spark, lake, valid, known) -> DataFrame:
    return _read(spark, lake, "ops", "ingest_log").select(
        "source", "file", "status", "rows_in", "rows_quarantined", "warnings", "ingested_at")


def _event_audit(spark, lake, valid, known) -> DataFrame:
    """Counts of events effective by `valid` but recorded more than 5 days after it."""
    b = (_read(spark, lake, "bronze", "hris")
         .select("emp_id", "event_type", F.to_date("effective_date").alias("eff"),
                 F.to_date("recorded_date").alias("rec"), "dept", "worker_type"))
    w = Window.partitionBy("emp_id", "event_type", "eff").orderBy("rec")
    b = b.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    hires = b.where("event_type = 'HIRE'").select(
        "emp_id", F.col("dept").alias("h_dept"), F.col("worker_type").alias("h_wt"))
    m = F.lit(valid).cast("date")
    late = b.where((F.col("eff") <= m) & (F.col("rec") > F.date_add(m, 5)))
    return (late.join(hires, "emp_id", "left")
            .groupBy(F.col("h_dept").alias("dept"), F.col("h_wt").alias("worker_type"),
                     "event_type").agg(F.count("*").alias("n")))


BUILDERS = {"employees": _employees, "compensation": _compensation,
            "candidates": _candidates, "metrics": _metrics,
            "metric_definitions": _metric_definitions, "check_results": _check_results,
            "ingest_log": _ingest_log, "event_audit": _event_audit}



def validate_policy(pol: dict) -> None:
    if not isinstance(pol.get("k_threshold"), int) or pol["k_threshold"] < 1:
        raise ValueError("k_threshold must be a positive integer")
    if pol.get("pseudonym_scope", "dataset") not in ("dataset", "global"):
        raise ValueError("pseudonym_scope must be 'dataset' or 'global'")
    for user, u in pol.get("users", {}).items():
        if u["role"] not in pol["roles"]:
            raise ValueError(f"user {user}: unknown role {u['role']}")
    for role, spec in pol["roles"].items():
        for ds, r in spec["datasets"].items():
            if ds not in BUILDERS:
                raise ValueError(f"{role}: unknown dataset {ds}")
            if r["rows"] not in ROW_RULES:
                raise ValueError(f"{role}.{ds}: unknown row rule {r['rows']}")
            bad = set(r["columns"].values()) - ACTIONS
            if bad:
                raise ValueError(f"{role}.{ds}: unknown actions {bad}")
            ka = r.get("k_anonymize")
            if ka is not None and ka != "quasi" and not isinstance(ka, list):
                raise ValueError(f"{role}.{ds}: k_anonymize must be 'quasi' or a list")
            if r.get("dept_slices", "all") not in ("all", "current_only"):
                raise ValueError(f"{role}.{ds}: unknown dept_slices value")


def load_policy(path: Path = POLICY_FILE) -> dict:
    pol = yaml.safe_load(Path(path).read_text())
    validate_policy(pol)
    return pol


def _salt(dataset: str, scope: str) -> str:
    base = os.environ.get("LEDGER_PII_SALT")
    if not base:
        if os.environ.get("LEDGER_ALLOW_DEV_SALT") != "1":
            raise RuntimeError("LEDGER_PII_SALT is not set")
        base = "dev-only-salt"
    return base + (f"|{dataset}" if scope == "dataset" else "")


def _mask(col: str, action: str, salt: str) -> Column:
    c = F.col(col)
    if action == "clear":
        return c
    if action == "hash":
        return F.substring(F.sha2(F.concat(F.lit(salt), c.cast("string")), 256), 1, 12)
    if action == "redact":
        return F.lit("REDACTED")
    if action == "band":
        lo = (F.floor(c / 25000) * 25000).cast("long")
        return F.concat(lo.cast("string"), F.lit("-"), (lo + 24999).cast("string"))
    if action == "partial_email":
        return F.regexp_replace(c, r"^(.)[^@]*(@.*)$", "$1***$2")
    raise ValueError(action)


def restrict_dept_slices(df: DataFrame) -> DataFrame:
    cur = None
    for m, spec in load_definitions().items():
        c = (F.col("metric") == m) & (F.col("metric_version") == int(spec["current_version"]))
        cur = c if cur is None else (cur | c)
    return df.where((F.col("dept") == "ALL") | (cur & (F.col("basis") == "latest")))


def suppress_small_cells(df: DataFrame, k: int, event_counts: bool = True) -> DataFrame:
    pop = F.when(F.col("metric") == "headcount", F.col("value")).otherwise(F.col("denominator"))
    small = F.coalesce(F.col("_pop"), F.lit(0.0)) < k
    if event_counts:
        events = ((F.col("metric") == "attrition_rate") & (F.col("numerator") > 0)
                  & (F.col("numerator") < k))
        small = small | F.coalesce(events, F.lit(False))
    d = df.withColumn("_pop", pop).withColumn("_small", (F.col("dept") != "ALL") & small)
    g = ["month_end", "metric", "metric_version", "basis"]
    d = d.withColumn("_n_small", F.sum(F.col("_small").cast("int")).over(Window.partitionBy(*g)))
    cand = (~F.col("_small")) & (F.col("dept") != "ALL")
    order = F.when(cand, F.col("_pop")).otherwise(F.lit(1e18))
    d = d.withColumn("_rn", F.row_number().over(Window.partitionBy(*g).orderBy(order, "dept")))
    secondary = (F.col("_n_small") == 1) & cand & (F.col("_rn") == 1)
    d = d.withColumn("suppressed", F.col("_small") | secondary)
    for c in ("value", "numerator", "denominator"):
        d = d.withColumn(c, F.when(F.col("suppressed"), F.lit(None).cast("double"))
                         .otherwise(F.col(c)))
    return d.drop("_pop", "_small", "_n_small", "_rn")


def _iso(s: str) -> str:
    try:
        return date.fromisoformat(str(s)).isoformat()
    except ValueError as e:
        raise AccessDenied("invalid date parameter") from e


class SecureAccess:
    def __init__(self, spark: SparkSession, lake: Path, policy: dict | None = None):
        self.spark, self.lake = spark, Path(lake)
        self.policy = deepcopy(policy) if policy else load_policy()
        validate_policy(self.policy)
        self.audit_path = str(self.lake / "ops" / "audit_log")

    def principal(self, user: str) -> Principal:
        u = self.policy.get("users", {}).get(user)
        if u is None:
            raise AccessDenied("unknown user")
        return Principal(user, u["role"], tuple(u.get("depts", [])))

    def _authenticate(self, p: Principal) -> None:
        if not self.policy.get("enforce_principals", True):
            return
        u = self.policy.get("users", {}).get(p.user)
        if u is None:
            raise AccessDenied("unknown user")
        if u["role"] != p.role or tuple(u.get("depts", [])) != tuple(p.depts):
            raise AccessDenied("principal does not match registry")

    def _rules(self, p: Principal, dataset: str) -> dict:
        role = self.policy["roles"].get(p.role)
        if role is None:
            raise AccessDenied(f"unknown role '{p.role}'")
        rules = role["datasets"].get(dataset)
        if rules is None:
            raise AccessDenied(f"role '{p.role}' has no access to '{dataset}'")
        return rules

    @staticmethod
    def _scope(df: DataFrame, rule: str, p: Principal) -> DataFrame:
        if rule == "all":
            return df
        scope = F.col("dept").isin(list(p.depts)) if p.depts else F.lit(False)
        if rule == "dept_scope_or_all":
            scope = scope | (F.col("dept") == "ALL")
        return df.where(scope)

    def _used_today(self, user: str) -> int:
        if not DeltaTable.isDeltaTable(self.spark, self.audit_path):
            return 0
        today = datetime.now(timezone.utc).date().isoformat()
        df = self.spark.read.format("delta").load(self.audit_path)
        r = (df.where((F.col("user") == user) & (F.col("ts") >= today))
             .agg(F.sum("rows_returned")).collect()[0][0])
        return int(r or 0)

    def _query(self, p, dataset, valid, known, where, limit) -> pd.DataFrame:
        self._authenticate(p)
        rules = self._rules(p, dataset)
        role = self.policy["roles"][p.role]
        valid, known = _iso(valid), _iso(known)
        if not role.get("time_travel", False) and (valid, known) != (DEFAULT_VALID, DEFAULT_KNOWN):
            raise AccessDenied("time travel is not permitted for this role")
        budget = role.get("daily_row_budget")
        if budget is not None and self._used_today(p.user) >= budget:
            raise AccessDenied("daily row budget exhausted")
        cols = rules["columns"]
        if len(where) > 5:
            raise AccessDenied("too many filters")
        for c in where:
            if cols.get(c) != "clear":
                raise AccessDenied(f"cannot filter on column '{c}'")

        k = self.policy["k_threshold"]
        df = BUILDERS[dataset](self.spark, self.lake, valid, known)
        if dataset == "metrics":
            if rules.get("dept_slices", "all") == "current_only":
                df = restrict_dept_slices(df)
            if rules.get("suppress"):
                df = suppress_small_cells(df, k, self.policy.get("event_count_suppression", True))
            else:
                df = df.withColumn("suppressed", F.lit(False))
        df = self._scope(df, rules["rows"], p)

        keep = {c: a for c, a in cols.items() if a != "drop"}
        salt = _salt(dataset, self.policy.get("pseudonym_scope", "dataset")) \
            if "hash" in keep.values() else ""
        df = df.select(*[_mask(c, a, salt).alias(c) for c, a in keep.items()])

        ka = rules.get("k_anonymize")
        if ka:
            qi = [c for c, a in keep.items() if a in ("clear", "band")] if ka == "quasi" else ka
            if qi:
                w = Window.partitionBy(*qi)
                df = df.withColumn("_n", F.count(F.lit(1)).over(w)).where(F.col("_n") >= k)
                df = df.drop("_n")
        for c, v in where.items():
            df = df.where(F.col(c) == F.lit(v))
        return df.limit(min(limit or role["max_rows"], role["max_rows"])).toPandas()

    def read(self, who, dataset: str, valid: str = DEFAULT_VALID, known: str = DEFAULT_KNOWN,
             where: dict | None = None, limit: int | None = None,
             purpose: str = "") -> pd.DataFrame:
        where, pdf, outcome, reason = where or {}, None, "allowed", ""
        p = who if isinstance(who, Principal) else Principal(str(who), "unknown")
        try:
            if isinstance(who, str):
                p = self.principal(who)
            pdf = self._query(p, dataset, valid, known, where, limit)
            return pdf
        except AccessDenied as e:
            outcome, reason = "denied", str(e)
            raise
        except Exception as e:
            outcome, reason = "error", type(e).__name__
            raise
        finally:
            self._audit({"user": p.user, "role": p.role, "dataset": dataset, "outcome": outcome,
                         "rows_returned": 0 if pdf is None else len(pdf),
                         "columns": [] if pdf is None else list(pdf.columns),
                         "filters": where, "valid": valid, "known": known,
                         "purpose": purpose, "reason": reason})

    def _audit(self, ev: dict) -> None:
        prev, seq = "GENESIS", 0
        if DeltaTable.isDeltaTable(self.spark, self.audit_path):
            last = (self.spark.read.format("delta").load(self.audit_path)
                    .orderBy(F.col("seq").desc()).limit(1).collect())
            if last:
                prev, seq = last[0]["row_hash"], last[0]["seq"] + 1
        ev = {**ev, "seq": seq, "ts": datetime.now(timezone.utc).isoformat()}
        payload = json.dumps(ev, sort_keys=True, default=str)
        row_hash = hashlib.sha256((prev + payload).encode()).hexdigest()
        row = (seq, ev["ts"], ev["user"], ev["role"], ev["dataset"], ev["outcome"],
               int(ev["rows_returned"]), payload, prev, row_hash)
        (self.spark.createDataFrame([row], AUDIT_SCHEMA)
             .write.format("delta").mode("append").save(self.audit_path))

    def verify_audit(self) -> dict:
        if not DeltaTable.isDeltaTable(self.spark, self.audit_path):
            return {"rows": 0, "ok": True, "first_bad_seq": None}
        rows = self.spark.read.format("delta").load(self.audit_path).orderBy("seq").collect()
        prev = "GENESIS"
        for i, r in enumerate(rows):
            p = json.loads(r["payload"])
            good = (r["seq"] == i and r["prev_hash"] == prev
                    and hashlib.sha256((prev + r["payload"]).encode()).hexdigest() == r["row_hash"]
                    and (p["seq"], p["user"], p["role"], p["dataset"], p["outcome"],
                         p["rows_returned"])
                    == (r["seq"], r["user"], r["role"], r["dataset"], r["outcome"],
                        r["rows_returned"]))
            if not good:
                return {"rows": len(rows), "ok": False, "first_bad_seq": i}
            prev = r["row_hash"]
        return {"rows": len(rows), "ok": True, "first_bad_seq": None}