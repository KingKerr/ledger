from __future__ import annotations

import json
import random
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

START = date(2024, 1, 1)
END = date(2026, 11, 30)
DEPTS = ["Engineering", "Research", "Product", "Sales", "Recruiting",
         "Finance", "People", "Legal", "Operations"]
COUNTRIES = ["US", "US", "US", "UK", "IE", "DE", "JP", "SG"]
HRIS_COLS = ["event_id", "emp_id", "event_type", "effective_date", "recorded_date",
             "full_name", "dept", "level", "worker_type", "country"]
COMP_COLS = ["event_id", "emp_id", "event_type", "effective_date", "recorded_date",
             "salary", "corrects_event_id"]


def _month_ends(start: date, end: date) -> list[date]:
    out, y, m = [], start.year, start.month
    while date(y, m, 1) <= end:
        ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
        out.append(date(ny, nm, 1) - timedelta(days=1))
        y, m = ny, nm
    return [d for d in out if d <= end]


def generate(out_dir, seed: int = 42, n_initial: int = 3000, monthly_hires: int = 60) -> dict:
    rng = random.Random(seed)
    fake = Faker()
    fake.seed_instance(seed)
    out = Path(out_dir)
    for sub in ("raw/hris", "raw/comp", "raw/ats", "truth"):
        (out / sub).mkdir(parents=True, exist_ok=True)

    hire_dates = [START - timedelta(days=rng.randint(30, 2000)) for _ in range(n_initial)]
    for me in _month_ends(START, END):
        for _ in range(max(1, rng.randint(monthly_hires - 15, monthly_hires + 15))):
            hire_dates.append(date(me.year, me.month, rng.randint(1, 28)))
    hire_dates.sort()

    events: list[dict] = []
    people: list[dict] = []

    def add(emp_id, etype, eff, **attrs):
        events.append({
            "event_id": f"E{len(events) + 1:07d}", "emp_id": emp_id, "event_type": etype,
            "effective_date": eff,
            "recorded_date": eff + timedelta(days=rng.randint(0, 3)), **attrs})

    for i, h in enumerate(hire_dates):
        emp_id = f"EMP{i + 1:05d}"
        level = rng.choices([1, 2, 3, 4, 5, 6], [18, 28, 25, 16, 9, 4])[0]
        wt = "contractor" if rng.random() < 0.08 else "employee"
        sal = round(60000 + level * 22000 + rng.gauss(0, 6000), -2)
        add(emp_id, "HIRE", h, full_name=fake.name(), dept=rng.choice(DEPTS), level=level,
            worker_type=wt, country=rng.choice(COUNTRIES), salary=sal)

        term = None
        if rng.random() < 0.30:
            cand = h + timedelta(days=rng.randint(60, 1500))
            if cand <= END:
                term = cand
        end = term or END

        sched, d = [], h
        while True:
            d += timedelta(days=rng.randint(300, 700))
            if d >= end:
                break
            if rng.random() < 0.45:
                sched.append((d, "PROMOTION"))
        for y in range(START.year, END.year + 1):
            md = date(y, 3, 15)
            if h < date(y, 1, 1) and md < end:
                sched.append((md, "MERIT"))
        sched.sort()

        cur_level, cur_sal = level, sal
        for d, t in sched:
            if t == "PROMOTION":
                if cur_level >= 7:
                    continue
                cur_level += 1
                cur_sal = round(cur_sal * 1.10, -2)
                add(emp_id, "PROMOTION", d, level=cur_level, salary=cur_sal)
            else:
                cur_sal = round(cur_sal * 1.03, -2)
                add(emp_id, "MERIT", d, salary=cur_sal)
        if term:
            add(emp_id, "TERMINATION", term)
        people.append({"emp_id": emp_id, "hire": h, "term": term, "worker_type": wt})

    hris = [{k: e.get(k) for k in HRIS_COLS}
            for e in events if e["event_type"] in ("HIRE", "PROMOTION", "TERMINATION")]
    comp = [{k: e.get(k) for k in COMP_COLS}
            for e in events if e["event_type"] in ("HIRE", "PROMOTION", "MERIT")]

    manifest: list[dict] = []

    def log(kind, source, r):
        manifest.append({
            "anomaly_id": f"A{len(manifest) + 1:04d}", "kind": kind, "source": source,
            "event_id": r["event_id"], "emp_id": r["emp_id"],
            "effective_date": str(r["effective_date"]), "recorded_date": str(r["recorded_date"])})

    def seed_anomalies(rows, source):
        extra = []
        for r in rows:
            et = r["event_type"]
            if et in ("PROMOTION", "MERIT") and rng.random() < 0.015:
                r["recorded_date"] = r["effective_date"] + timedelta(days=rng.randint(30, 120))
                log("backdated", source, r)
            elif et == "TERMINATION" and rng.random() < 0.02:
                r["recorded_date"] = r["effective_date"] + timedelta(days=rng.randint(20, 60))
                log("late_termination", source, r)
            if rng.random() < 0.005:
                dup = dict(r)
                dup["event_id"] = r["event_id"] + "-R"
                extra.append(dup)
                log("duplicate", source, dup)
        rows.extend(extra)

    seed_anomalies(hris, "hris")
    seed_anomalies(comp, "comp")

    corrections = []
    for r in comp:
        if r["event_type"] in ("PROMOTION", "MERIT") and rng.random() < 0.005:
            c = dict(r)
            c.update(event_id=r["event_id"] + "-C", event_type="CORRECTION",
                     corrects_event_id=r["event_id"],
                     salary=round(r["salary"] * rng.uniform(0.9, 1.1), -2),
                     recorded_date=r["effective_date"] + timedelta(days=rng.randint(10, 90)))
            corrections.append(c)
            log("correction", "comp", c)
    comp.extend(corrections)

    for j in range(20):
        eff = START + timedelta(days=rng.randint(0, 900))
        o = {"event_id": f"ORPH{j + 1:03d}", "emp_id": f"EMP9{j + 1:04d}", "event_type": "HIRE",
             "effective_date": eff, "recorded_date": eff, "salary": 90000.0,
             "corrects_event_id": None}
        comp.append(o)
        log("orphan_comp", "comp", o)

    ats = []
    for e in events:
        if e["event_type"] == "HIRE" and e["effective_date"] >= START:
            h = e["effective_date"]
            req = f"REQ{len(ats) + 1:06d}"
            ats.append({
                "app_id": f"APP{len(ats) + 1:06d}", "req_id": req,
                "candidate_name": e["full_name"], "candidate_email": fake.email(),
                "applied_date": h - timedelta(days=rng.randint(25, 90)),
                "offer_date": h - timedelta(days=rng.randint(5, 20)),
                "status": "hired", "hired_emp_id": e["emp_id"]})
            for _ in range(rng.randint(2, 6)):
                ats.append({
                    "app_id": f"APP{len(ats) + 1:06d}", "req_id": req,
                    "candidate_name": fake.name(), "candidate_email": fake.email(),
                    "applied_date": h - timedelta(days=rng.randint(25, 120)),
                    "offer_date": None, "status": "rejected", "hired_emp_id": None})

    truth = []
    for me in _month_ends(START, END):
        live = [p for p in people if p["hire"] <= me and (p["term"] is None or p["term"] > me)]
        truth.append({
            "month_end": me,
            "employees": sum(p["worker_type"] == "employee" for p in live),
            "contractors": sum(p["worker_type"] == "contractor" for p in live)})

    def write(rows, path, cols, sort):
        df = pd.DataFrame(rows, columns=cols).sort_values(sort, kind="stable")
        df.to_csv(out / path, index=False)

    write(hris, "raw/hris/events.csv", HRIS_COLS, ["recorded_date", "event_id"])
    write(comp, "raw/comp/comp_events.csv", COMP_COLS, ["recorded_date", "event_id"])
    write(ats, "raw/ats/applications.csv", list(ats[0].keys()), ["app_id"])
    write(truth, "truth/headcount_monthly.csv", ["month_end", "employees", "contractors"],
          ["month_end"])
    (out / "truth/anomalies.json").write_text(json.dumps(manifest, indent=2))

    kinds: dict[str, int] = {}
    for a in manifest:
        kinds[a["kind"]] = kinds.get(a["kind"], 0) + 1
    return {"people": len(people), "hris_rows": len(hris), "comp_rows": len(comp),
            "ats_rows": len(ats), "anomalies": kinds}