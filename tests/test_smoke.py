from ledger.spark import get_spark


def test_delta_roundtrip(tmp_path):
    spark = get_spark("test")
    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a")], ["id", "v"]).write.format("delta").save(path)
    assert spark.read.format("delta").load(path).count() == 1