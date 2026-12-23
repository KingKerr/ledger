from __future__ import annotations

import json
from dataclasses import dataclass, field

import pandas as pd

from ledger.secure import SecureAccess

USER = "tracer"
DIMS = ("metric_version", "basis", "dept")
TOL = {"headcount": 0.5, "attrition_rate": 0.0006, "time_to_hire_days": 0.06}
CAUSE = {"metric_version": "definition_version", "basis": "restatement_basis",
         "dept": "scope_department"}
ACTION = {
    "definition_version": "Use one definition version, or label each report with its version.",
    "restatement_basis": "Compare reports on the same knowledge basis, or state the as-of date.",
    "scope_department": "Confirm both reports cover the same organizational scope.",
    "compound": "Align definition version, knowledge basis and scope before comparing.",
    "unexplained": "Check the source report's filters and refresh date, then run `ledger check`.",
    "no_discrepancy": "",
}


@dataclass
class Claim:
    metric: str
    month_end: str
    value_a: float
    value_b: float
    dept: str = "ALL"
    dept_b: str | None = None
    label_a: str = "Report A"
    label_b: str = "Report B"


@dataclass
class Evidence:
    source: str
    detail: str


@dataclass
class Finding:
    cause: str
    confidence: float
    summary: str
    evidence: list = field(default_factory=list)
    residual: float | None = None
    recommendation: str = ""

    def to_markdown(self) -> str:
        lines = [f"Cause: {self.cause} (confidence {self.confidence:.0%})", "", self.summary, ""]
        lines += [f"- {e.detail} (`{e.source}`)" for e in self.evidence]
        if self.recommendation:
            lines += ["", f"Recommended action: {self.recommendation}"]
        return "\n".join(lines)


def _desc(r) -> str:
    return f"v{int(r['metric_version'])}, {r['basis']} basis, dept {r['dept']}"


def _src(metric: str, month: str, r) -> str:
    return (f"gold.metrics_monthly[metric={metric}, month_end={month}, "
            f"version={int(r['metric_version'])}, basis={r['basis']}, dept={r['dept']}]")


def _lookup(cand: pd.DataFrame, ver, basis, dept):
    r = cand[(cand["metric_version"] == ver) & (cand["basis"] == basis) & (cand["dept"] == dept)]
    return None if r.empty else r.iloc[0]


class Tracer:
    def __init__(self, sa: SecureAccess, user: str = USER):
        self.sa, self.user = sa, user

    def _read(self, dataset: str, **kw) -> pd.DataFrame:
        return self.sa.read(self.user, dataset, purpose="tracer", **kw)

    def definitions(self, metric: str) -> dict:
        df = self._read("metric_definitions", where={"metric": metric}, limit=50)
        return {int(r["version"]): {"description": r["description"],
                                    "params": json.loads(r["params"] or "{}")}
                for _, r in df.iterrows()}

    def candidates(self, c: Claim, depts: list[str]) -> pd.DataFrame:
        df = self._read("metrics", where={"metric": c.metric, "month_end": c.month_end},
                        limit=5000)
        df = df[df["dept"].isin(depts)]
        return df.sort_values(list(DIMS)).reset_index(drop=True)

    def _quality_context(self) -> Evidence:
        log = self._read("ingest_log", limit=200)
        if log.empty:
            return Evidence("ops.ingest_log", "No ingest history is recorded")
        recent = log.sort_values("ingested_at", ascending=False).head(30)
        bad = recent[recent["status"].isin(["rejected", "purged"])]
        quarantined = int(recent["rows_quarantined"].fillna(0).sum())
        if len(bad) or quarantined:
            return Evidence("ops.ingest_log",
                            f"{len(bad)} rejected or purged batches and {quarantined} quarantined "
                            f"rows among the last {len(recent)} batches")
        return Evidence("ops.ingest_log", f"No rejected batches or quarantined rows in the last "
                                          f"{len(recent)} batches")

    def _late_events(self, month_end: str, dept: str, include_contractors: bool) -> tuple:
        ev = self._read("event_audit", valid=month_end, limit=1000)
        if dept != "ALL":
            ev = ev[ev["dept"] == dept]
        if not include_contractors:
            ev = ev[ev["worker_type"] == "employee"]
        terms = int(ev[ev["event_type"] == "TERMINATION"]["n"].sum())
        hires = int(ev[ev["event_type"] == "HIRE"]["n"].sum())
        return hires, terms

    def _explain(self, c: Claim, dim: str, cur, nxt, delta: float, defs: dict) -> tuple:
        ev, ok = [], True
        ev.append(Evidence(_src(c.metric, c.month_end, nxt),
                           f"Moving from {_desc(cur)} to {_desc(nxt)} changes the value by "
                           f"{delta:+g}"))
        if dim == "metric_version":
            va, vb = int(cur["metric_version"]), int(nxt["metric_version"])
            da, db = defs.get(va, {}), defs.get(vb, {})
            pa, pb = da.get("params", {}), db.get("params", {})
            diff = {k: (pa.get(k), pb.get(k)) for k in sorted(set(pa) | set(pb))
                    if pa.get(k) != pb.get(k)}
            ev.append(Evidence("gold.metric_definitions",
                               f"v{va}: {da.get('description')}; v{vb}: {db.get('description')}; "
                               f"differing parameters (v{va}, v{vb}): {diff}"))
            if c.metric == "attrition_rate":
                ev.append(Evidence(_src(c.metric, c.month_end, nxt),
                                   f"Same terminations numerator ({cur['numerator']:g}), "
                                   f"denominators {cur['denominator']:g} vs {nxt['denominator']:g}"))
        elif dim == "basis":
            lat, rep = (cur, nxt) if cur["basis"] == "latest" else (nxt, cur)
            if c.metric == "headcount":
                inc = defs.get(int(lat["metric_version"]), {}).get("params", {}).get(
                    "include_contractors", False)
                hires, terms = self._late_events(c.month_end, lat["dept"], bool(inc))
                observed = float(lat["value"] - rep["value"])
                ok = abs((hires - terms) - observed) <= 0.5
                ev.append(Evidence(
                    "gold.event_audit",
                    f"{terms} terminations and {hires} hires effective by {c.month_end} were "
                    f"recorded after the as-reported cutoff; they account for "
                    f"{hires - terms:+d} of the observed {observed:+g}"
                    + ("" if ok else " (does not fully reconcile)")))
            else:
                ev.append(Evidence("docs/metrics.md", "As-reported values exclude events "
                                   "recorded after the reporting cutoff; latest includes them"))
        else:
            total = _lookup(self._cand, cur["metric_version"], cur["basis"], "ALL")
            if total is not None and float(total["value"]):
                dept_row = nxt if nxt["dept"] != "ALL" else cur
                ev.append(Evidence(_src(c.metric, c.month_end, dept_row),
                                   f"Department {dept_row['dept']} is "
                                   f"{float(dept_row['value']) / float(total['value']):.1%} of "
                                   f"the company total"))
        return ev, ok

    def investigate(self, c: Claim) -> Finding:
        depts = sorted({c.dept, c.dept_b or c.dept})
        cand = self.candidates(c, depts)
        self._cand = cand
        if cand.empty:
            return Finding("unexplained", 0.0, "No published values exist for that metric "
                           "and month.", recommendation="Check the metric name and month.")
        defs = self.definitions(c.metric)
        tol = TOL.get(c.metric, 0.5)
        ca, cb = cand[cand["dept"] == c.dept], cand[cand["dept"] == (c.dept_b or c.dept)]
        ma = ca[(ca["value"] - c.value_a).abs() <= tol]
        mb = cb[(cb["value"] - c.value_b).abs() <= tol]
        if ma.empty or mb.empty:
            return self._unexplained(c, ca, cb, ma, mb, defs, tol)
        if abs(c.value_a - c.value_b) <= tol:
            return Finding("no_discrepancy", 1.0, "The two values agree within tolerance.")

        best = None
        for _, a in ma.iterrows():
            for _, b in mb.iterrows():
                diff = [d for d in DIMS if a[d] != b[d]]
                if diff and (best is None or len(diff) < len(best[2])):
                    best = (a, b, diff)
        a, b, diff = best
        cur, steps, evidence, verified = a, [], [], True
        for d in DIMS:
            if d not in diff:
                continue
            t = {k: cur[k] for k in DIMS}
            t[d] = b[d]
            nxt = _lookup(cand, t["metric_version"], t["basis"], t["dept"])
            if nxt is None:
                break
            delta = float(nxt["value"] - cur["value"])
            ev, ok = self._explain(c, d, cur, nxt, delta, defs)
            evidence += ev
            verified = verified and ok
            steps.append((d, delta))
            cur = nxt
        resolved = all(cur[d] == b[d] for d in DIMS)
        leftover = float(b["value"] - cur["value"])
        cause = CAUSE[diff[0]] if len(diff) == 1 else "compound"
        confidence = 0.95 if len(diff) == 1 else 0.9
        if not resolved or abs(leftover) > tol or not verified:
            confidence = 0.7
        parts = ", ".join(f"{CAUSE[d]} ({delta:+g})" for d, delta in steps)
        summary = (f"{c.label_a} matches {c.metric} ({_desc(a)}); {c.label_b} matches "
                   f"{c.metric} ({_desc(b)}). The gap of {c.value_b - c.value_a:+g} comes from "
                   f"{parts}.")
        return Finding(cause, confidence, summary, evidence, leftover if abs(leftover) > tol
                       else 0.0, ACTION[cause])

    def _unexplained(self, c, ca, cb, ma, mb, defs, tol) -> Finding:
        evidence, residuals = [], []
        for label, v, m, pool in ((c.label_a, c.value_a, ma, ca), (c.label_b, c.value_b, mb, cb)):
            if m.empty:
                near = pool.loc[(pool["value"] - v).abs().idxmin()]
                res = float(v - near["value"])
                residuals.append(res)
                evidence.append(Evidence(_src(c.metric, c.month_end, near),
                                         f"{label} reported {v:g}; the nearest published value "
                                         f"is {float(near['value']):g} ({_desc(near)}), "
                                         f"residual {res:+g}"))
        evidence.append(self._quality_context())
        cause, conf, text = "unexplained", 0.0, "Neither published values nor late-recorded "
        text += "events explain the reported number."
        if c.metric == "headcount" and residuals:
            res = abs(residuals[0])
            v1 = _lookup(self._cand, 1, "latest", c.dept)
            v2 = _lookup(self._cand, 2, "latest", c.dept)
            hires, terms = self._late_events(c.month_end, c.dept, False)
            if v1 is not None and v2 is not None and abs(res - abs(v1["value"] - v2["value"])) <= 0.5 \
                    and res > 0:
                cause, conf = "likely_definition_version", 0.5
                text = (f"The residual of {residuals[0]:+g} equals the contractor count "
                        f"({abs(float(v1['value'] - v2['value'])):g}); a different definition "
                        f"on a different snapshot is likely.")
            elif res > 0 and res == terms:
                cause, conf = "likely_restatement_basis", 0.5
                text = (f"The residual of {residuals[0]:+g} equals the number of late-recorded "
                        f"terminations ({terms}).")
            
        return Finding(cause, conf, text, evidence, residuals[0] if residuals else None,
                       ACTION["unexplained"])


def make_cases(sa: SecureAccess, user: str = USER) -> list:
    m = sa.read(user, "metrics", limit=5000, purpose="tracer-eval")
    m["month_end"] = m["month_end"].astype(str)

    def v(metric, month, ver, basis="latest", dept="ALL"):
        r = m[(m["metric"] == metric) & (m["month_end"] == month) & (m["metric_version"] == ver)
              & (m["basis"] == basis) & (m["dept"] == dept)]
        return None if r.empty else float(r.iloc[0]["value"])

    months = sorted(m[m["metric"] == "headcount"]["month_end"].unique())
    mid, cases = months[len(months) // 2], []
    a, b = v("headcount", mid, 1), v("headcount", mid, 2)
    if a is not None and b is not None and a != b:
        cases.append(("version_difference", Claim("headcount", mid, a, b, label_a="Finance",
                                                  label_b="People Analytics"),
                      "definition_version"))
    rest = next((mo for mo in months
                 if v("headcount", mo, 2) != v("headcount", mo, 2, "as_reported")), None)
    if rest:
        cases.append(("restatement", Claim("headcount", rest, v("headcount", rest, 2, "as_reported"),
                                           v("headcount", rest, 2)), "restatement_basis"))
        x, y = v("headcount", rest, 1, "as_reported"), v("headcount", rest, 2)
        if x != y:
            cases.append(("compound", Claim("headcount", rest, x, y), "compound"))
    att = next((mo for mo in months
                if v("attrition_rate", mo, 1) is not None and v("attrition_rate", mo, 2) is not None
                and abs(v("attrition_rate", mo, 1) - v("attrition_rate", mo, 2)) > 0.0012), None)
    if att:
        cases.append(("attrition_definition", Claim("attrition_rate", att, v("attrition_rate", att, 1),
                                                    v("attrition_rate", att, 2)),
                      "definition_version"))
    dept = sorted(d for d in m["dept"].unique() if d != "ALL")[0]
    cases.append(("scope", Claim("headcount", mid, b, v("headcount", mid, 2, dept=dept),
                                 dept_b=dept), "scope_department"))
    tth = next((mo for mo in months
                if v("time_to_hire_days", mo, 1) is not None and v("time_to_hire_days", mo, 2)
                is not None and abs(v("time_to_hire_days", mo, 1) - v("time_to_hire_days", mo, 2))
                > 0.2), None)
    if tth:
        cases.append(("time_to_hire_definition", Claim("time_to_hire_days", tth,
                                                        v("time_to_hire_days", tth, 1),
                                                        v("time_to_hire_days", tth, 2)),
                      "definition_version"))
    cases.append(("no_published_match", Claim("headcount", mid, b, b + 7.5), "unexplained"))
    cases.append(("already_agree", Claim("headcount", mid, b, b), "no_discrepancy"))
    return cases


def evaluate(tracer: Tracer, cases: list) -> pd.DataFrame:
    rows = []
    for name, claim, expected in cases:
        f = tracer.investigate(claim)
        rows.append({"case": name, "expected": expected, "actual": f.cause,
                     "correct": f.cause == expected, "confidence": f.confidence})
    return pd.DataFrame(rows)