CREATE MATERIALIZED VIEW commits_per_month
COMMENT 'Commit volume by month'
AS SELECT
  date_trunc('month', committed_ts) AS month,
  count(*) AS commits,
  count(DISTINCT author) AS authors
FROM commits
GROUP BY 1;

CREATE MATERIALIZED VIEW top_authors
COMMENT 'Most active authors'
AS SELECT
  author,
  count(*) AS commits,
  min(committed_ts) AS first_commit,
  max(committed_ts) AS last_commit
FROM commits
GROUP BY author;

CREATE MATERIALIZED VIEW component_activity
COMMENT 'Commits per Spark component tag (SQL, CORE, SS, CONNECT, ...)'
AS SELECT upper(component) AS component, count(*) AS commits
FROM (SELECT explode(components) AS component FROM commits)
GROUP BY 1;
