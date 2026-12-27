-- Select any statement, then: Cmd+Shift+P -> "Tasks: Run Task" -> "SQL: run selection"
SELECT (SELECT count(*) FROM pulse.raw_commits) AS raw,
       (SELECT count(*) FROM pulse.commits) AS accepted,
       (SELECT count(*) FROM pulse.quarantine_commits) AS quarantined,
       (SELECT count(*) FROM pulse.commit_audit) AS audit;

SELECT component, commits FROM pulse.component_activity ORDER BY commits DESC LIMIT 10;

SELECT date_format(month,'yyyy-MM') AS month, commits, authors FROM pulse.commits_per_month ORDER BY month;

SELECT status, issues FROM pulse.status_summary ORDER BY issues DESC;

SELECT _source_file, count(*) AS rows FROM pulse.raw_commits GROUP BY 1 ORDER BY 1;

SHOW TABLES IN pulse;
