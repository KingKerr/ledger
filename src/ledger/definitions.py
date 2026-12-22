from dagster import Definitions

from ledger.assets import bronze_ats, bronze_comp, bronze_hris

defs = Definitions(assets=[bronze_hris, bronze_comp, bronze_ats])