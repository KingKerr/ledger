import pytest

from ledger.bronze import ingest_file
from ledger.generator import generate
from ledger.gold import build_gold
from ledger.silver import build_silver
from ledger.spark import get_spark


@pytest.fixture(scope="session")
def env(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("env")
    spark, lake = get_spark("t"), tmp / "lake"
    generate(tmp, seed=5, n_initial=300, monthly_hires=8)
    for src, rel in (("hris", "hris/events.csv"), ("comp", "comp/comp_events.csv"),
                     ("ats", "ats/applications.csv")):
        ingest_file(spark, src, tmp / "raw" / rel, lake)
    build_silver(spark, lake)
    build_gold(spark, lake)
    return spark, lake, tmp