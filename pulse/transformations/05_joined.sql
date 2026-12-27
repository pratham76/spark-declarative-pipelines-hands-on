CREATE MATERIALIZED VIEW status_summary
COMMENT 'How many issues sit in each status right now'
AS SELECT status, count(*) AS issues FROM jira_status GROUP BY status;

CREATE MATERIALIZED VIEW issue_throughput
COMMENT 'Commits joined to the current status of their issue'
AS SELECT c.jira_id, s.status, count(*) AS commits, min(c.committed_ts) AS first_commit
FROM commits c JOIN jira_status s ON c.jira_id = s.jira_id
GROUP BY c.jira_id, s.status;
