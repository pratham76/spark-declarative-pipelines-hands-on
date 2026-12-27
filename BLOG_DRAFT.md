# Spark Declarative Pipelines, Hands-On: Building a Data Pipeline from Spark's Own Git History

*A beginner-friendly tour of SDP on your laptop with PySpark 4.2, VS Code, and no cluster.*

Most Spark Declarative Pipelines (SDP) tutorials process the same fictional orders and customers. For this one I
used a dataset every Spark user can relate to: the commit history of Apache Spark itself. Spark's new pipeline
framework, processing Spark's own history.

Commit subjects like `[SPARK-12345][SQL][FOLLOWUP] Fix ...` have real structure (an issue id, component tags) to
parse, and a few commits break the pattern, which gives our data-quality step something real to catch.

By the end you'll have a working pipeline with streaming tables, materialized views, SQL and Python side by side,
incremental runs, and refresh controls, all driven from VS Code.

![The project in VS Code: one pipeline folder, five transformation files](images/s1-project-tree.png)

## The idea in one minute

With plain Spark you write *how* to move data: read, transform, `writeStream`, pick a checkpoint path, schedule
things in the right order. With SDP you declare *what* each dataset is, and the framework works out the order,
manages checkpoints, and runs it.

You define three kinds of dataset:

| Dataset | Declared with | Think of it as |
|---|---|---|
| **Streaming table** | `@dp.table` returning a streaming DataFrame | A table that only processes *new* data on each run |
| **Materialized view** | `@dp.materialized_view` or `CREATE MATERIALIZED VIEW` | A table recomputed from its definition each run |
| **Temporary view** | `@dp.temporary_view` | A named step that is not published as a table |

SDP builds the dependency graph by looking at which tables each dataset reads (`spark.read.table(...)`,
`spark.readStream.table(...)`, or a `FROM` clause in SQL). You never say "run A before B".

The command line has three commands: `init` (scaffold a project), `dry-run` (validate without touching data), and
`run` (execute).

## What we'll build

```
landing/commits/*.jsonl ──> raw_commits ──┬──> commits ─────────┬──> commit_audit
                           (bronze)       │    (accepted)       ├──> commits_per_month
                                          └──> quarantine_      ├──> top_authors
                                               commits          └──> component_activity
                                               (rejected)
landing/jira_events/*.jsonl ──> jira_events ──> jira_status ──> status_summary, issue_throughput
```

Bronze holds the data as it arrives. Silver splits it into rows that pass a quality rule and rows that don't.
Gold builds the summaries. The data arrives in four batches (about 7,400 commits from June 2025 onward), so you can
watch incremental processing happen.

## Setup

You need JDK 17 or newer, Python 3.11 or 3.12, and [uv](https://docs.astral.sh/uv/).

```bash
uv venv --python 3.12 .venv && source .venv/bin/activate
uv pip install "pyspark[pipelines]==4.2.1" "pandas<3"
```

In VS Code, open the project folder, pick `.venv/bin/python` as the interpreter, and accept the recommended
extensions. The project includes VS Code tasks, so every step below is a Command Palette entry
(**Tasks: Run Task**): `SDP: dry-run`, `SDP: run`, `Land batch + run`, and `SQL: run selection`.

![The pipeline steps as VS Code tasks in the Command Palette](images/s2-tasks.png)

A pipeline project is just two things: a spec file and a folder of transformations.

```yaml
# pulse/spark-pipeline.yml
name: spark_pulse
storage: file:///.../checkpoints      # where SDP keeps streaming checkpoints
database: pulse                       # tables are created here (create it first)
libraries:
  - glob:
      include: transformations/**     # every .py and .sql file here is part of the pipeline
configuration:
  spark.pulse.data_dir: /.../landing  # our own setting, read from code
```

Two small setup notes. The `database` must exist before the first run (`CREATE DATABASE pulse`). And Spark's static
settings, such as the warehouse directory, belong in `conf/spark-defaults.conf` rather than in the spec; the spec's
`configuration:` block is for settings you can change at runtime.

![The whole pipeline spec: nine lines of YAML](images/s3-spec.webp)

## Step 1: Bronze, a streaming table

```python
# 01_bronze.py
from pyspark import pipelines as dp
from pyspark.sql import functions as F

DATA = spark.conf.get("spark.pulse.data_dir")
COMMIT_SCHEMA = "sha string, author string, email string, committed_at string, subject string"

@dp.table(comment="Raw commit metadata, exactly as it lands.")
def raw_commits():
    return (
        spark.readStream.format("json").schema(COMMIT_SCHEMA)
        .load(f"{DATA}/commits")
        .withColumn("_source_file", F.col("_metadata.file_name"))
    )
```

That's the whole ingestion layer. There is no `writeStream`, no checkpoint path, and no `trigger`. Two things worth
noticing: `spark` is simply available, because in 4.2 the framework provides it to every pipeline file; and the
function body is just a DataFrame, so everything you already know about Spark applies.

Because it's a streaming table, each run reads only the files that arrived since the last run.

## Step 2: Dry run

Before touching any data, ask SDP to validate the whole graph:

```bash
./sdp.sh dry-run
```

It loads every file, resolves every table reference, and checks the plan, then reports `Run is COMPLETED` without
reading or writing data. It's fast, and it's an excellent check for CI.

![dry-run output: the graph resolves and the run completes](images/s4-dry-run.webp)

## Step 3: Silver, a quality rule that quarantines instead of dropping

We want only commits that have a sha, a valid timestamp, and a `SPARK-nnnn` issue id. A good pattern is to send
failing rows to their own table, with a reason, so nothing disappears silently.

```python
# 02_silver.py (simplified excerpt; the repo version also distinguishes missing_sha / bad_timestamp)
RULE = "sha IS NOT NULL AND committed_ts IS NOT NULL AND jira_id <> ''"

@dp.table(comment="Commits that passed the quality rule.")
def commits():
    return parse(spark.readStream.table("raw_commits")).where(RULE)

@dp.table(comment="Commits that failed the rule, with the reason.")
def quarantine_commits():
    return (
        parse(spark.readStream.table("raw_commits")).where(f"NOT ({RULE})")
        .select("*", F.lit("no_jira_id").alias("reason"))
    )
```

`parse()` is an ordinary Python function that extracts the issue id and the component tags from the subject. It's
a good example of how SDP code stays plain Python: share logic with functions, not framework features.

> **Tip:** start a transformation with `select(...)` rather than `withColumn(...)` when it reads another dataset in
> the pipeline. It keeps the dependency tracking simple and predictable.

Out of 7,395 commits, **7,146 passed and 249 were quarantined**. Looking at them, they're overwhelmingly `[MINOR]`
housekeeping commits (docstring typos, test cleanups) that deliberately skip an issue id. The rule surfaced a real
project convention.

## Step 4: Gold, SQL materialized views in the same pipeline

Drop a `.sql` file next to the Python files, and it's part of the same graph:

```sql
-- 03_marts.sql
CREATE MATERIALIZED VIEW component_activity AS
SELECT upper(component) AS component, count(*) AS commits
FROM (SELECT explode(components) AS component FROM commits)
GROUP BY 1;
```

It reads `commits`, which is defined in Python. SDP resolves the reference across languages and runs the view
after `commits` is up to date. We also define `commits_per_month` and `top_authors` the same way.

![Python and SQL files side by side in one pipeline](images/s5-silver-and-marts.webp)

## Step 5: Run it, one batch at a time

The **Land batch + run** task copies the next batch of files into `landing/` and runs the pipeline. After each
batch, the invariant holds: raw = accepted + quarantined = audit.

| After landing | raw | accepted | quarantined | audit |
|---|---|---|---|---|
| batch 1 | 1,849 | 1,785 | 64 | 1,849 |
| batch 2 | 3,698 | 3,590 | 108 | 3,698 |
| batch 3 | 5,547 | 5,351 | 196 | 5,547 |
| batch 4 | 7,395 | 7,146 | 249 | 7,395 |

Each run ingested only the new file; the materialized views were recomputed. Checking that these counts agree is a
cheap habit that I'd recommend for any pipeline.

![Landing batch 2 and running: flows move from QUEUED to RUNNING to COMPLETED in dependency order](images/s6-run-log.webp)

## Step 6: Look at the results

`queries.sql` plus the **SQL: run selection** task is a notebook-free way to look at the tables. Highlight a query,
run the task, and the result prints in the terminal panel.

```
SQL     3,096        CORE    617        BUILD    435        SS     407
PYTHON  1,218        INFRA   471        CONNECT  418
```

SQL is the most active area of Spark by a wide margin, followed by Python. Monthly commit volume grew from roughly
330 a month in mid-2025 to 430-570 over the last four months (the first and last months are partial).

![Commits per component, top 10](images/s7-components.png)

![Commits per month, June 2025 to December 2026](images/s8-monthly.png)

## Step 7: Keeping the latest state of a change feed

The second source is a feed of issue status changes (`In Progress`, `Resolved`, `Reopened`, plus deletes). *This
feed is synthetic, generated from the commit order, to give us updates and deletes to work with.* We want the
latest status per issue:

```python
@dp.materialized_view(comment="Latest status per issue.")
def jira_status():
    w = Window.partitionBy("jira_id").orderBy(F.col("seq").desc())
    return (
        spark.read.table("jira_events")
        .select("jira_id", "status", "seq", "op", F.row_number().over(w).alias("rn"))
        .where("rn = 1 AND op <> 'DELETE'")
        .select("jira_id", "status", "seq")
    )
```

Keep the highest sequence number per key, drop keys whose latest event is a delete, and out-of-order events lose
automatically. The result: **6,180 live issues, 5,730 Resolved and 450 Reopened**, which I confirmed with an
independent calculation in plain Python.

Spark 4.2 also adds `create_auto_cdc_flow`, which declares this kind of upsert behaviour directly. It needs a target
table format that supports row-level MERGE, such as Iceberg, so it's a natural next step once you move beyond
local Parquet tables.

## Step 8: Refresh controls

Sometimes you want to rebuild rather than increment:

```bash
./sdp.sh run --full-refresh commits      # rebuild one table from scratch
./sdp.sh run --full-refresh-all          # rebuild everything
```

The first rebuilt only `commits` and left everything else alone.

![A selective full refresh: only commits is rebuilt, every other flow is excluded](images/s9-full-refresh.png)

## Step 9: Mistakes are caught early

Let's make a mistake on purpose. Two materialized views that read each other:

```python
@dp.materialized_view
def a(): return spark.read.table("b")

@dp.materialized_view
def b(): return spark.read.table("a")
```

`dry-run` stops before any data moves:

```
Circular dependencies are not supported in a pipeline.
```

Because the whole graph is built and checked up front, structural mistakes like this surface in the dry run rather
than halfway through a long job.

![dry-run catches a circular dependency before any data moves](images/s10-cycle.png)

## Cheat sheet

| I want to... | Use |
|---|---|
| Ingest files incrementally | `@dp.table` + `spark.readStream` |
| Build a summary recomputed each run | `@dp.materialized_view` or `CREATE MATERIALIZED VIEW` |
| Name an intermediate step without publishing it | `@dp.temporary_view` |
| Validate everything without running | `spark-pipelines dry-run` |
| Rebuild one table / everything | `run --full-refresh <name>` / `run --full-refresh-all` |
| Mix Python and SQL | Put both in `transformations/` |
| Write to an external system | `dp.create_sink` |

## Where to go next

- Try your own data in `landing/`: any folder of JSON or CSV files works.
- Add a sink with `dp.create_sink` to push a table to an external system.
- Explore `create_auto_cdc_flow` on an Iceberg-backed catalog.
- Run the same project against a real cluster using the `--remote` option.

All the code is in the accompanying repository: the pipeline, the data exporter, the VS Code tasks, and a
step-by-step README.
