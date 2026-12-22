from dagster import Definitions, asset

from ledger.spark import data_dir, get_spark


@asset
def smoke_table() -> None:
    spark = get_spark()
    df = spark.createDataFrame([(1, "ok")], ["id", "status"])
    df.write.format("delta").mode("overwrite").save(f"{data_dir()}/smoke")


defs = Definitions(assets=[smoke_table])