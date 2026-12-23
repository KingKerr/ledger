from pathlib import Path

from dagster import AssetCheckResult, AssetCheckSeverity, asset_check

from ledger import quality as q
from ledger.assets import (bronze_ats, bronze_comp, bronze_hris, gold_metrics,
                           silver_comp_history, silver_employment_history)
from ledger.spark import data_dir, get_spark


def _res(o: q.Outcome) -> AssetCheckResult:
    sev = AssetCheckSeverity.ERROR if o.severity == "ERROR" else AssetCheckSeverity.WARN
    return AssetCheckResult(passed=o.passed, severity=sev, metadata=o.metadata)


def _check(asset_def, name, fn, blocking=False):
    @asset_check(asset=asset_def, name=name, blocking=blocking)
    def _c() -> AssetCheckResult:
        return _res(fn(get_spark(), Path(data_dir()) / "lakehouse"))
    return _c


all_checks = []
for _asset, _src in ((bronze_hris, "hris"), (bronze_comp, "comp"), (bronze_ats, "ats")):
    all_checks += [
        _check(_asset, "quarantine_rate",
               lambda sp, lk, s=_src: q.check_quarantine_rate(sp, lk, s), blocking=True),
        _check(_asset, "freshness", lambda sp, lk, s=_src: q.check_freshness(sp, lk, s)),
        _check(_asset, "batch_volume", lambda sp, lk, s=_src: q.check_batch_volume(sp, lk, s)),
    ]

all_checks += [
    _check(silver_employment_history, "unique_keys",
           lambda sp, lk: q.check_unique_keys(sp, lk, "employment_history"), blocking=True),
    _check(silver_employment_history, "interval_integrity",
           lambda sp, lk: q.check_interval_integrity(sp, lk, "employment_history"), blocking=True),
    _check(silver_employment_history, "headcount_reconciles_to_source",
           q.check_headcount_reconciliation, blocking=True),
    _check(silver_comp_history, "unique_keys",
           lambda sp, lk: q.check_unique_keys(sp, lk, "comp_history"), blocking=True),
    _check(silver_comp_history, "interval_integrity",
           lambda sp, lk: q.check_interval_integrity(sp, lk, "comp_history"), blocking=True),
    _check(silver_comp_history, "employees_exist", q.check_comp_referential_integrity),
    _check(gold_metrics, "dept_slices_sum_to_total", q.check_dept_sums),
    _check(gold_metrics, "attrition_in_bounds", q.check_attrition_bounds),
    _check(gold_metrics, "reported_not_below_latest", q.check_reported_vs_latest),
    _check(gold_metrics, "ats_hired_employees_exist", q.check_ats_referential_integrity),
]