from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Every [TAG] in a commit subject, e.g. [SPARK-123][SQL][FOLLOWUP] ...
TAGS = r"regexp_extract_all(subject, '\\[([^\\]]+)\\]', 1)"

# Tags that are not Spark components
NOT_COMPONENTS = (
    "SPARK-[0-9]+|MINOR|FOLLOWUP|FOLLOW-UP|TEST|TESTS|DOC|DOCS|HOTFIX"
)


def parse(df):
    """Shared parsing step: issue id, timestamp and component tags."""
    components = f"filter({TAGS}, t -> NOT t RLIKE '^({NOT_COMPONENTS})$')"
    return df.select(
        "*",
        F.to_timestamp("committed_at").alias("committed_ts"),
        F.regexp_extract("subject", r"(SPARK-\d+)", 1).alias("jira_id"),
        F.expr(components).alias("components"),
    )


# Data quality: one rule, two tables.
# Rows that pass go to `commits`; rows that fail go to `quarantine_commits`
# with a reason, so nothing disappears silently.
RULE = "sha IS NOT NULL AND committed_ts IS NOT NULL AND jira_id <> ''"


@dp.table(comment="Commits that passed the quality rule.")
def commits():
    return parse(spark.readStream.table("raw_commits")).where(RULE)


@dp.table(comment="Commits that failed the rule, with the reason.")
def quarantine_commits():
    return (
        parse(spark.readStream.table("raw_commits"))
        .where(f"NOT ({RULE})")
        .select(
            "*",
            F.when(F.col("sha").isNull(), "missing_sha")
            .when(F.col("committed_ts").isNull(), "bad_timestamp")
            .otherwise("no_jira_id")
            .alias("reason"),
        )
    )


# One audit table: every commit with its disposition
# (accepted, or the reason it was quarantined).
@dp.table(comment="Every commit with its disposition.")
def commit_audit():
    good = (
        spark.readStream.table("commits")
        .select("sha", "subject", F.lit("accepted").alias("disposition"))
    )
    bad = (
        spark.readStream.table("quarantine_commits")
        .select("sha", "subject", F.col("reason").alias("disposition"))
    )
    return good.unionByName(bad)
