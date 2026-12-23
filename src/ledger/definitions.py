from dagster import AssetSelection, Definitions, define_asset_job

from ledger.assets import (bronze_ats, bronze_comp, bronze_hris, gold_metrics,
                           silver_comp_history, silver_employment_history)
from ledger.checks import all_checks

defs = Definitions(
    assets=[bronze_hris, bronze_comp, bronze_ats, silver_employment_history,
            silver_comp_history, gold_metrics],
    asset_checks=all_checks,
    jobs=[define_asset_job("full_refresh", selection=AssetSelection.all())],
)