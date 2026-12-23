import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession



def get_spark(app: str = "ledger") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master("local[2]")
        .config("spark.driver.memory", os.environ.get("LEDGER_SPARK_MEM", "4g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def data_dir() -> str:
    return os.environ.get("LEDGER_DATA_DIR", "data")