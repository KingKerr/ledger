from __future__ import annotations

import json
import random
import shutil
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable

import pandas as pd
from pyspark.sql import functions as F

from ledger import quality as q
from ledger.bronze import ingest_file, ingest_pending, purge_batch
from ledger.generator import generate
from ledger.gold import build_gold
from ledger.silver import _read, as_of, build_silver, restatement
from ledger.spark import get_spark

SOURCES = {"hris": ("hris/events.csv", "recorded_date"),
           "comp": ("comp/comp_events.csv", "recorded_date"),
           "ats": ("ats/applications.csv", "applied_date")}
CUT = "2026-10-01"
LATE_RECORDED = "2026-12-10"
ROUND = ("value", "numerator", "denominator")


def _period(d: str) -> str:
    return "history" if d < "2024-01-01" else f"{d[:4]}-Q{(int(d[5:7]) - 1) // 3 + 1}"


def build_baseline(root, seed: int = 11, n_initial: int = 400, monthly_hires: int = 10) -> dict:
    root = Path(root)
    if root.exists():
        shutil.rmtree(root)
    spark = get_spark("chaos")
    generate(root / "world", seed=seed, n_initial=n_initial, monthly_hires=monthly_hires)
    (root / "clean").mkdir(parents=True)
    for s, (rel, col) in SOURCES.items():
        df = pd.read_csv(root / "world/raw" / rel, dtype=str)
        df[df[col] >= CUT].to_csv(root / "clean" / f"{s}_delivery.csv", index=False)
        pre = df[df[col] < CUT].copy()
        pre["_p"] = pre[col].map(_period)
        d = root / "landing" / s
        d.mkdir(parents=True)
        for p, g in pre.groupby("_p"):
            g.drop(columns="_p").to_csv(d / f"{s}_{p}.csv", index=False)

    base, ref = root / "base_lake", root / "ref_lake"
    for s in SOURCES:
        ingest_pending(spark, s, root / "landing", base)
    build_silver(spark, base)
    build_gold(spark, base)

    shutil.copytree(base, ref)
    for s in SOURCES:
        ingest_file(spark, s, root / "clean" / f"{s}_delivery.csv", ref)
    build_silver(spark, ref)
    build_gold(spark, ref)
    outs = q.run_all(spark, ref) + [
        q.check_batch_volume(spark, ref, s, file=f"{s}_delivery.csv") for s in SOURCES]
    meta = {"seed": seed, "baseline_failing": [o.name for o in outs if not o.passed],
            "volume_ratios": {o.name: o.metadata.get("ratio") for o in outs if "volume" in o.name}}
    (root / "meta.json").write_text(json.dumps(meta, indent=2))
    return meta


@dataclass
class Ctx:
    delivery: dict
    rng: random.Random
    spark: object = None
    base_lake: Path | None = None

    def active(self, valid: str, max_level: int = 7, seg_before: str | None = None) -> dict:
        h = _read(self.spark, self.base_lake, "silver", "employment_history")
        df = as_of(h, valid, "9999-12-30").where(
            f"status = 'active' AND worker_type = 'employee' AND level <= {max_level}")
        if seg_before:
            df = df.where(F.col("valid_from") < F.lit(seg_before).cast("date"))
        return {r["emp_id"]: int(r["level"]) for r in df.select("emp_id", "level").collect()}


def _rand_date(rng, a: str, b: str) -> str:
    d0, d1 = date.fromisoformat(a), date.fromisoformat(b)
    return (d0 + timedelta(days=rng.randint(0, (d1 - d0).days))).isoformat()


def _hris_rows(ctx: Ctx, rows: list[dict]) -> pd.DataFrame:
    cols = list(ctx.delivery["hris"].columns)
    return pd.DataFrame([{c: r.get(c) for c in cols} for r in rows], columns=cols)


def s_missing_column(ctx):
    return {"hris": ctx.delivery["hris"].drop(columns=["level"])}, {}


def s_extra_column(ctx):
    d = ctx.delivery["hris"].copy()
    d["cost_center"] = "CC100"
    return {"hris": d}, {}


def s_null_spike(ctx):
    d = ctx.delivery["hris"].copy()
    d.loc[d["event_type"] == "HIRE", "dept"] = None
    return {"hris": d}, {}


def s_duplicates(ctx):
    out = {}
    for s in ("hris", "comp"):
        df = ctx.delivery[s]
        out[s] = pd.concat([df, df.sample(frac=0.25, random_state=5)], ignore_index=True)
    return out, {}


def s_truncated(ctx):
    return {"hris": ctx.delivery["hris"].sample(frac=0.25, random_state=3).sort_index()}, {}


def s_salary_scaling(ctx):
    d = ctx.delivery["comp"].copy()
    idx = d.sample(frac=0.15, random_state=4).index
    d.loc[idx, "salary"] = (d.loc[idx, "salary"].astype(float) * 1.8).round(-2).astype(str)
    return {"comp": d}, {}


def s_late_terminations(ctx):
    ids = sorted(ctx.active("2026-09-30", seg_before="2025-06-01"))
    if len(ids) < 10:
        raise RuntimeError("not enough eligible employees; rebuild baseline with more employees")
    pick = ctx.rng.sample(ids, min(30, len(ids)))
    rows = [{"event_id": f"E9{i:06d}", "emp_id": e, "event_type": "TERMINATION",
             "effective_date": _rand_date(ctx.rng, "2025-07-01", "2026-08-31"),
             "recorded_date": LATE_RECORDED} for i, e in enumerate(pick, 1)]
    out = pd.concat([ctx.delivery["hris"], _hris_rows(ctx, rows)], ignore_index=True)
    return {"hris": out}, {"injected": len(pick)}


def s_backdated_promotions(ctx):
    levels = ctx.active("2026-06-30", max_level=6, seg_before="2026-02-01")
    if len(levels) < 10:
        raise RuntimeError("not enough eligible employees; rebuild baseline with more employees")
    pick = ctx.rng.sample(sorted(levels), min(25, len(levels)))
    rows = [{"event_id": f"E9{i:06d}", "emp_id": e, "event_type": "PROMOTION",
             "effective_date": _rand_date(ctx.rng, "2026-02-15", "2026-06-15"),
             "recorded_date": LATE_RECORDED, "level": str(levels[e] + 1)}
            for i, e in enumerate(pick, 1)]
    out = pd.concat([ctx.delivery["hris"], _hris_rows(ctx, rows)], ignore_index=True)
    return {"hris": out}, {"injected": len(pick)}


def _drift(spark, a_lake, b_lake, table_path: tuple, where: str | None = None, rnd=()) -> int:
    layer, table = table_path
    a, b = _read(spark, a_lake, layer, table), _read(spark, b_lake, layer, table)
    if where:
        a, b = a.where(where), b.where(where)
    for c in rnd:
        a, b = a.withColumn(c, F.round(c, 6)), b.withColumn(c, F.round(c, 6))
    return a.exceptAll(b).count() + b.exceptAll(a).count()


def _impact(spark, lake, ref) -> int:
    return (_drift(spark, lake, ref, ("silver", "employment_history"))
            + _drift(spark, lake, ref, ("silver", "comp_history"))
            + _drift(spark, lake, ref, ("gold", "metrics_monthly"), rnd=ROUND))


def v_late_terminations(spark, lake, ref, info):
    g = ("gold", "metrics_monthly")
    reported = _drift(spark, lake, ref, g, "basis = 'as_reported'", ROUND)
    latest = _drift(spark, lake, ref, g, "basis = 'latest'", ROUND)
    return reported == 0 and latest > 0, {"as_reported_drift_rows": reported,
                                          "latest_drift_rows": latest}


def v_backdated(spark, lake, ref, info):
    a = restatement(spark, lake, "2026-06-30", "2026-12-01", "2026-12-31")["employees_changed"]
    b = restatement(spark, ref, "2026-06-30", "2026-12-01", "2026-12-31")["employees_changed"]
    gold = _drift(spark, lake, ref, ("gold", "metrics_monthly"), rnd=ROUND)
    return (a - b == info["injected"]) and gold == 0, {
        "extra_restated_employees": a - b, "injected": info["injected"], "gold_drift_rows": gold}


@dataclass
class Scenario:
    name: str
    kind: str
    description: str
    expected: str
    expected_no_volume: str
    inject: Callable
    verify: Callable | None = None


SCENARIOS = {s.name: s for s in [
    Scenario("missing_column", "fault", "Delivery drops a required column (schema drift)",
             "contained", "contained", s_missing_column),
    Scenario("extra_column", "fault", "Delivery adds an unexpected column",
             "warned", "warned", s_extra_column),
    Scenario("null_spike", "fault", "Department is null on every hire row",
             "contained", "contained", s_null_spike),
    Scenario("duplicate_rows", "fault", "25% of rows delivered twice (retry storm)",
             "absorbed", "absorbed", s_duplicates),
    Scenario("truncated_delivery", "fault", "Only 25% of HRIS rows arrive (valid but incomplete)",
             "contained", "caught_late", s_truncated),
    Scenario("silent_salary_scaling", "fault", "15% of salaries inflated 1.8x (plausible values)",
             "missed", "missed", s_salary_scaling),
    Scenario("late_terminations", "restatement",
             "30 terminations recorded months after they took effect",
             "restatement_ok", "restatement_ok", s_late_terminations, v_late_terminations),
    Scenario("backdated_promotions", "restatement",
             "25 promotions recorded months after they took effect",
             "restatement_ok", "restatement_ok", s_backdated_promotions, v_backdated),
]}


def run_scenario(spark, root, sc: Scenario, volume: bool = True) -> dict:
    root = Path(root)
    base_fail = set(json.loads((root / "meta.json").read_text())["baseline_failing"])
    ref = root / "ref_lake"
    sb = root / "sandbox" / sc.name
    if sb.exists():
        shutil.rmtree(sb)
    lake = sb / "lake"
    shutil.copytree(root / "base_lake", lake)
    clean = {s: pd.read_csv(root / "clean" / f"{s}_delivery.csv", dtype=str) for s in SOURCES}
    ctx = Ctx({k: v.copy() for k, v in clean.items()},
              random.Random(sum(map(ord, sc.name))), spark, root / "base_lake")
    mods, info = sc.inject(ctx)

    def vol_checks():
        return [q.check_batch_volume(spark, lake, s, file=f"{s}_delivery.csv")
                for s in SOURCES] if volume else []

    t0 = time.perf_counter()
    results, detected_by = {}, []
    for s in SOURCES:
        path = sb / "landing" / s / f"{s}_delivery.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        mods.get(s, clean[s]).to_csv(path, index=False)
        results[s] = ingest_file(spark, s, path, lake)
        if results[s]["status"] == "rejected":
            detected_by.append(f"{s}_batch_rejected_by_contract")
        elif results[s]["warnings"]:
            detected_by.append(f"{s}_contract_warning")

    gate = [q.check_quarantine_rate(spark, lake, s) for s in SOURCES] + vol_checks()
    gate_fail = [o for o in gate if not o.passed and o.name not in base_fail]
    detected_by += [o.name for o in gate_fail]
    blocked = (any(r["status"] == "rejected" for r in results.values())
               or any(o.severity == "ERROR" for o in gate_fail))
    t_detect = time.perf_counter()

    post_fail, impact = [], 0
    if not blocked:
        build_silver(spark, lake)
        build_gold(spark, lake)
        post_fail = [o for o in q.run_all(spark, lake) + vol_checks()
                     if not o.passed and o.name not in base_fail]
        detected_by += [o.name for o in post_fail if o.name not in detected_by]
        if post_fail:
            t_detect = time.perf_counter()
        impact = _impact(spark, lake, ref)

    detail = {}
    if blocked:
        actual = "contained"
    elif any(o.severity == "ERROR" for o in post_fail):
        actual = "caught_late"
    elif detected_by:
        actual = "warned"
    elif sc.kind == "restatement":
        ok, detail = sc.verify(spark, lake, ref, info)
        actual = "restatement_ok" if ok else "restatement_failed"
    else:
        actual = "absorbed" if impact == 0 else "missed"

    recovered, recovery_s = None, None
    if actual in ("contained", "caught_late", "warned"):
        for s, r in results.items():
            if s in mods and r["status"] == "ingested":
                purge_batch(spark, lake, s, r["batch_id"])
        for s in mods:
            ingest_file(spark, s, root / "clean" / f"{s}_delivery.csv", lake)
        build_silver(spark, lake)
        build_gold(spark, lake)
        still = [o for o in q.run_all(spark, lake) + vol_checks()
                 if not o.passed and o.severity == "ERROR" and o.name not in base_fail]
        recovered = (not still) and _impact(spark, lake, ref) == 0
        recovery_s = round(time.perf_counter() - t_detect, 1)

    expected = sc.expected if volume else sc.expected_no_volume
    return {"name": sc.name, "kind": sc.kind, "description": sc.description,
            "expected": expected, "actual": actual, "matches": actual == expected,
            "detected_by": detected_by, "impact_rows": impact,
            "detect_seconds": round(t_detect - t0, 1) if detected_by else None,
            "recovery_seconds": recovery_s, "recovered": recovered, "detail": detail}


METHOD = """\
Each scenario injects a fault into the latest delivery, runs the pipeline with its gates, and
classifies the outcome:

- **contained**: stopped before silver was rebuilt (contract rejection or a blocking gate).
- **caught_late**: a check failed only after silver and gold had been rebuilt.
- **warned**: flagged at warning level, pipeline continued.
- **absorbed**: nothing flagged and downstream tables are identical to a clean run.
- **missed**: nothing flagged but downstream tables differ from a clean run.
- **restatement_ok**: a legitimate late record changed history exactly as the bitemporal model
  says it should (the as-reported view is unchanged, the latest view is restated).

"Rows affected" counts rows in silver and gold that differ from a clean run. Recovery time is the
time from detection until the recovered tables match the clean run and all checks pass.
"""


def _fmt(x) -> str:
    return "n/a" if x is None else str(x)


def write_report(results: dict, path, volume: bool) -> None:
    rows = [results[n] for n in SCENARIOS if n in results]
    lines = ["# Chaos scorecard", "",
             f"Generated {datetime.now():%Y-%m-%d %H:%M}. "
             f"Batch-volume check: {'enabled' if volume else 'disabled'}.", "", METHOD,
             "| Scenario | Fault | Expected | Actual | Match | Detected by | Detect (s) "
             "| Recovery (s) | Rows affected |",
             "|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        lines.append(
            f"| {r['name']} | {r['description']} | {r['expected']} | {r['actual']} "
            f"| {'yes' if r['matches'] else 'NO'} | {', '.join(r['detected_by']) or 'nothing'} "
            f"| {_fmt(r['detect_seconds'])} | {_fmt(r['recovery_seconds'])} "
            f"| {r['impact_rows']} |")
    counts: dict[str, int] = {}
    for r in rows:
        counts[r["actual"]] = counts.get(r["actual"], 0) + 1
    lines += ["", "## Summary", "",
              f"{sum(r['matches'] for r in rows)} of {len(rows)} scenarios matched expectations. "
              + ", ".join(f"{v} {k}" for k, v in sorted(counts.items())) + ".", ""]
    missed = [r for r in rows if r["actual"] == "missed"]
    if missed:
        lines += ["## Known gaps", ""] + [
            f"- **{r['name']}**: {r['description']}. No current check detects it." for r in missed]
    Path(path).write_text("\n".join(lines) + "\n")