from pyspark import pipelines as dp
from pyspark.sql import functions as F

DATA = spark.conf.get("spark.pulse.data_dir")  # `spark` is injected by the framework in 4.2

COMMIT_SCHEMA = "sha string, author string, email string, committed_at string, subject string"


@dp.table(comment="Raw commit metadata, exactly as it lands. One row per commit.")
def raw_commits():
    return (
        spark.readStream.format("json")
        .schema(COMMIT_SCHEMA)
        .load(f"{DATA}/commits")
        .withColumn("_source_file", F.col("_metadata.file_name"))
    )
