from pyspark import pipelines as dp


@dp.materialized_view
def a():
    return spark.read.table("b")


@dp.materialized_view
def b():
    return spark.read.table("a")
