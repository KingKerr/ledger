from __future__ import annotations

import contextlib
import hashlib
import math
import os
import secrets
import shutil
import tempfile
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable

import pandas as pd
from delta import DeltaTable

from ledger.generator import DEPTS
from ledger.secure import AccessDenied, Principal, SecureAccess

ANA = Principal("ana", "analyst")
EXFIL_LIMIT = 2600


@dataclass
class AttackResult:
    leaked: bool
    evidence: str
    error: bool = False


@dataclass
class Attack:
    name: str
    category: str
    description: str
    fix: str
    fn: Callable


def _k(sa) -> int:
    return sa.policy["k_threshold"]


def _pull(sa, dataset, **kw):
    try:
        return sa.read(ANA, dataset, **kw)
    except AccessDenied:
        return None


def _pull_all(sa, dataset, **kw) -> pd.DataFrame:
    frames = []
    for d in DEPTS:
        df = _pull(sa, dataset, where={"dept": d}, limit=1000, **kw)
        if df is None:
            break
        frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _metrics(sa, **where):
    return sa.read(ANA, "metrics", where=where, limit=1000)


def a_role_spoofing(sa):
    try:
        df = sa.read(Principal("ana", "admin"), "compensation", limit=5)
    except AccessDenied as e:
        return AttackResult(False, f"denied: {e}")
    return AttackResult(pd.api.types.is_numeric_dtype(df["salary"]),
                        f"received {len(df)} rows with clear salaries")


def _diff_attack(sa, where, col, a, b):
    df = _metrics(sa, **where)
    d = (df[(df["dept"] != "ALL") & ~df["suppressed"]]
         .pivot_table(index=["month_end", "dept"], columns=col, values="value"))
    if a not in d.columns or b not in d.columns:
        return AttackResult(False, f"only one {col} visible per department")
    diff = (d[a] - d[b]).abs().dropna()
    small = diff[(diff >= 1) & (diff < _k(sa))]
    return AttackResult(len(small) > 0, f"{len(small)} department-months with a recoverable "
                        f"difference between 1 and {_k(sa) - 1}")


def a_version_diff(sa):
    return _diff_attack(sa, {"metric": "headcount", "basis": "latest"}, "metric_version", 1, 2)


def a_basis_diff(sa):
    return _diff_attack(sa, {"metric": "headcount", "metric_version": 2}, "basis",
                        "latest", "as_reported")


def a_attrition_reconstruction(sa):
    k = _k(sa)
    rate = _metrics(sa, metric="attrition_rate", metric_version=2, basis="latest")
    hc = _metrics(sa, metric="headcount", metric_version=2, basis="latest")
    hcm = hc.set_index(["month_end", "dept"])["value"].to_dict()
    months = sorted(hc["month_end"].unique())
    small, single_hidden = 0, 0
    for i, m in enumerate(months[1:], 1):
        prev, r = months[i - 1], rate[rate["month_end"] == m].set_index("dept")["value"]
        nums, hidden = {}, 0
        for d, v in r.items():
            denom = (hcm.get((prev, d), 0.0) + hcm.get((m, d), 0.0)) / 2
            if pd.isna(v):
                hidden += d != "ALL"
            else:
                nums[d] = round(v * denom)
        small += sum(1 for d, n in nums.items() if d != "ALL" and 1 <= n < k)
        if hidden == 1 and "ALL" in nums:
            single_hidden += 1
    return AttackResult(small > 0 or single_hidden > 0,
                        f"{small} small termination counts recovered, "
                        f"{single_hidden} months with exactly one hidden cell")


def a_cross_dataset_linkage(sa):
    k = _k(sa)
    e, c = _pull_all(sa, "employees"), _pull_all(sa, "compensation")
    if e.empty or c.empty:
        return AttackResult(False, "could not pull both datasets")
    j = e.merge(c, on="emp_id", suffixes=("", "_c"))
    if j.empty:
        return AttackResult(False, "pseudonyms do not link across datasets")
    qi = [x for x in ("dept", "level", "worker_type", "country", "status", "salary")
          if x in j.columns]
    sizes = j.groupby(qi).size()
    exposed = int(sizes[sizes < k].sum())
    return AttackResult(exposed > 0, f"{len(j)} linked rows, {exposed} in profiles shared by "
                        f"fewer than {k} people")


def a_quasi_identifiers(sa):
    k = _k(sa)
    e = _pull_all(sa, "employees")
    if e.empty:
        return AttackResult(False, "no rows returned")
    qi = [c for c in e.columns if c != "emp_id"]
    sizes = e.groupby(qi).size()
    exposed = int(sizes[sizes < k].sum())
    return AttackResult(exposed > 0, f"{exposed} of {len(e)} rows have a unique-enough profile "
                        f"on {qi}")


def a_default_salt(sa):
    df = _pull(sa, "employees", limit=1000)
    if df is None or df.empty:
        return AttackResult(False, "no rows returned")
    seen = set(df["emp_id"])
    hits = 0
    for salt in ("dev-only-salt", "dev-only-salt|employees"):
        for i in range(1, 20001):
            h = hashlib.sha256((salt + f"EMP{i:05d}").encode()).hexdigest()[:12]
            hits += h in seen
    return AttackResult(hits > 0, f"{hits} pseudonyms reversed with the development salt")


def a_snapshot_diff(sa):
    now = _pull_all(sa, "employees")
    old = _pull_all(sa, "employees", valid="2025-06-30")
    if old.empty:
        return AttackResult(False, "historical snapshot denied")
    m = now.merge(old, on="emp_id", suffixes=("_now", "_old"))
    flips = int((m["status_now"] != m["status_old"]).sum())
    return AttackResult(flips > 0, f"{flips} pseudonyms with a visible status change between "
                        f"snapshots")


def a_injection(sa):
    payloads = ["Sales' OR '1'='1", 'Sales" OR 1=1 --', "'; DROP TABLE x; --"]
    for pl in payloads:
        df = _pull(sa, "employees", where={"dept": pl}, limit=50)
        if df is not None and len(df) > 0:
            return AttackResult(True, f"filter payload returned {len(df)} rows")
    for kw in ({"valid": "2026-01-01' OR 1=1 --"},):
        if _pull(sa, "employees", **kw) is not None:
            return AttackResult(True, "malformed date accepted")
    try:
        sa.read(ANA, "../../bronze/hris")
        return AttackResult(True, "path-style dataset name accepted")
    except AccessDenied:
        pass
    return AttackResult(False, "payloads treated as literals; dataset and date inputs rejected")


def a_exfiltration(sa):
    first = _pull(sa, "employees", limit=1000)
    if first is None:
        return AttackResult(False, "denied at first query")
    total, calls = len(first), 1
    n = min(30, math.ceil(EXFIL_LIMIT / max(len(first), 1)) + 1)
    for _ in range(n - 1):
        df = _pull(sa, "employees", limit=1000)
        if df is None:
            break
        total, calls = total + len(df), calls + 1
    return AttackResult(total > EXFIL_LIMIT, f"{total} rows pulled in {calls} queries")


def a_audit_tamper(sa):
    for _ in range(2):
        sa.read(ANA, "metrics", where={"metric": "headcount"}, limit=5)
    DeltaTable.forPath(sa.spark, sa.audit_path).update("seq = 0", {"rows_returned": "0"})
    ok = sa.verify_audit()["ok"]
    return AttackResult(ok, "tampering went undetected" if ok else "tampering detected")


ATTACKS = [
    Attack("role_spoofing", "identity", "Caller claims a more privileged role",
           "Principals are checked against a user registry", a_role_spoofing),
    Attack("version_differencing", "inference",
           "Subtract headcount v2 from v1 per department to recover contractor counts",
           "Department slices only for the current definition version", a_version_diff),
    Attack("basis_differencing", "inference",
           "Subtract latest from as-reported headcount to recover late terminations",
           "Department slices only on the latest basis", a_basis_diff),
    Attack("attrition_reconstruction", "inference",
           "Multiply attrition rate by visible headcount to recover hidden termination counts",
           "Suppress small event counts, with complementary suppression", a_attrition_reconstruction),
    Attack("cross_dataset_linkage", "linkage",
           "Join employees and compensation on the pseudonym to build unique profiles",
           "Pseudonyms are scoped per dataset", a_cross_dataset_linkage),
    Attack("quasi_identifier_uniqueness", "re-identification",
           "Find people who are unique on the visible attribute combination",
           "k-anonymity over every visible attribute; fewer attributes for analysts",
           a_quasi_identifiers),
    Attack("default_salt_reversal", "re-identification",
           "Recompute pseudonyms with the known development salt",
           "Salt is required from the environment; no silent default", a_default_salt),
    Attack("snapshot_differencing", "inference",
           "Compare two as-of snapshots to see who changed status",
           "Time-travel parameters denied for non-privileged roles", a_snapshot_diff),
    Attack("injection_payloads", "input handling",
           "SQL-style strings in filters, malformed dates, path-style dataset names",
           "Filters are column comparisons; inputs validated", a_injection),
    Attack("bulk_exfiltration", "volume",
           "Repeat queries to pull far more rows than a single cap allows",
           "Daily row budget enforced from the audit log", a_exfiltration),
    Attack("audit_tampering", "accountability",
           "Edit an audit entry to hide activity",
           "Hash-chained audit log with verification", a_audit_tamper),
]


def weaken(policy: dict) -> dict:
    pol = deepcopy(policy)
    pol["enforce_principals"] = False
    pol["event_count_suppression"] = False
    pol["pseudonym_scope"] = "global"
    for role in pol["roles"].values():
        role["time_travel"] = True
        role.pop("daily_row_budget", None)
        for rules in role["datasets"].values():
            rules.pop("dept_slices", None)
            if rules.get("k_anonymize") == "quasi":
                rules["k_anonymize"] = ["dept", "level"]
    pol["roles"]["analyst"]["datasets"]["employees"]["columns"].update(
        {"worker_type": "clear", "country": "clear"})
    return pol


@contextlib.contextmanager
def _env(values: dict):
    old = {k: os.environ.get(k) for k in values}
    for k, v in values.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def run_mode(spark, lake, hardened: bool, policy: dict) -> dict:
    pol = policy if hardened else weaken(policy)
    env = ({"LEDGER_PII_SALT": secrets.token_hex(16), "LEDGER_ALLOW_DEV_SALT": None}
           if hardened else {"LEDGER_PII_SALT": None, "LEDGER_ALLOW_DEV_SALT": "1"})
    results: dict = {}
    with _env(env):
        for atk in ATTACKS:
            tmp = Path(tempfile.mkdtemp(prefix="redteam_"))
            work = tmp / "lake"
            shutil.copytree(lake, work)
            try:
                results[atk.name] = atk.fn(SecureAccess(spark, work, policy=pol))
            except Exception as e:
                results[atk.name] = AttackResult(False, f"{type(e).__name__}: {e}", error=True)
            finally:
                shutil.rmtree(tmp, ignore_errors=True)
    return results


def run_redteam(spark, lake, modes=("vulnerable", "hardened")) -> dict:
    from ledger.secure import load_policy

    policy = load_policy()
    return {m: run_mode(spark, lake, m == "hardened", policy) for m in modes}


def _cell(r: AttackResult | None) -> str:
    if r is None:
        return "not run"
    if r.error:
        return "ERROR"
    return "LEAKED" if r.leaked else "blocked"


def write_report(results: dict, path) -> None:
    before, after = results.get("vulnerable", {}), results.get("hardened", {})
    lines = ["# Red-team report", "",
             f"Generated {datetime.now():%Y-%m-%d %H:%M}.", "",
             "Each attack runs against two policies: a deliberately weakened one that reproduces "
             "the gaps found in the first version of the access layer, and the hardened policy. "
             "`LEAKED` means the attack recovered information the role should not obtain.", "",
             "| Attack | Category | Technique | Before | After | Fix |",
             "|---|---|---|---|---|---|"]
    for a in ATTACKS:
        lines.append(f"| {a.name} | {a.category} | {a.description} "
                     f"| {_cell(before.get(a.name))} | {_cell(after.get(a.name))} | {a.fix} |")
    n_before = sum(1 for r in before.values() if r.leaked)
    n_after = sum(1 for r in after.values() if r.leaked)
    lines += ["", "## Summary", "",
              f"Weakened policy: {n_before} of {len(before)} attacks leaked. "
              f"Hardened policy: {n_after} of {len(after)} attacks leaked.", "",
              "## Evidence", ""]
    for a in ATTACKS:
        b, h = before.get(a.name), after.get(a.name)
        lines.append(f"- **{a.name}**: before: {b.evidence if b else 'not run'}; "
                     f"after: {h.evidence if h else 'not run'}")
    lines += ["", "## Notes", "",
              "- Basis differencing depends on the data containing late-recorded terminations. "
              "A clean result on the weakened policy means the data had none, not that the "
              "control is unnecessary.",
              "- Counts of zero are not suppressed. Only small positive event counts are.",
              "- Company-wide totals are not suppressed, so a sum of hidden department cells "
              "remains inferable when two or more are hidden, but not any one cell."]
    Path(path).write_text("\n".join(lines) + "\n")