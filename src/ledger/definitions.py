from dagster import Definitions

from ledger.assets import bronze_ats, bronze_comp, bronze_hris, silver_employment_history, silver_comp_history

defs = Definitions(assets=[bronze_hris, bronze_comp, bronze_ats, silver_employment_history, silver_comp_history])