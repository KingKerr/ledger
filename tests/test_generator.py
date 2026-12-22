import hashlib
import json
from pathlib import Path

import pandas as pd

from ledger.generator import generate

FILES = ["raw/hris/events.csv", "raw/comp/comp_events.csv",
         "raw/ats/applications.csv", "truth/headcount_monthly.csv", "truth/anomalies.json"]


def _h(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def test_deterministic(tmp_path):
    generate(tmp_path / "a", seed=7, n_initial=200, monthly_hires=5)
    generate(tmp_path / "b", seed=7, n_initial=200, monthly_hires=5)
    for f in FILES:
        assert _h(tmp_path / "a" / f) == _h(tmp_path / "b" / f)


def test_all_anomaly_kinds_seeded(tmp_path):
    summary = generate(tmp_path, seed=1, n_initial=1500, monthly_hires=30)
    expected = {"backdated", "late_termination", "duplicate", "correction", "orphan_comp"}
    assert expected <= set(summary["anomalies"])
    manifest = json.loads((tmp_path / "truth/anomalies.json").read_text())
    assert len(manifest) == sum(summary["anomalies"].values())


def test_truth_headcount_sane(tmp_path):
    generate(tmp_path, seed=3, n_initial=300, monthly_hires=10)
    t = pd.read_csv(tmp_path / "truth/headcount_monthly.csv")
    assert (t["employees"] > 0).all() and len(t) == 35