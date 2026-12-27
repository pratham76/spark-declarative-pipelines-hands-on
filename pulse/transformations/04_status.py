from pyspark import pipelines as dp
from pyspark.sql import functions as F, Window

DATA = spark.conf.get("spark.pulse.data_dir")


@dp.table(comment="Issue status change feed (synthetic), as it lands.")
def jira_events():
    return (
        spark.readStream.format("json")
        .schema("jira_id string, status string, seq long, op string")
        .load(f"{DATA}/jira_events")
    )


# Latest state per key: keep the highest-seq event for each issue and drop issues whose latest event
# is a DELETE. Out-of-order events lose automatically because their seq is lower.
@dp.materialized_view(comment="Latest status per issue.")
def jira_status():
    w = Window.partitionBy("jira_id").orderBy(F.col("seq").desc())
    return (
        spark.read.table("jira_events")
        .select("jira_id", "status", "seq", "op", F.row_number().over(w).alias("rn"))
        .where("rn = 1 AND op <> 'DELETE'")
        .select("jira_id", "status", "seq")
    )
