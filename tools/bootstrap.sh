#!/usr/bin/env bash
# Writes the machine-specific files for wherever this folder lives:
#   conf/spark-defaults.conf and each project's spark-pipeline.yml (from its .template).
# RUN=demo tools/bootstrap.sh  -> uses landing_demo/ and checkpoints_demo/ (a fresh, empty run)
set -euo pipefail
R="$(cd "$(dirname "$0")/.." && pwd)"
SUF="${RUN:+_$RUN}"
mkdir -p "$R/conf" "$R/landing$SUF/commits" "$R/landing$SUF/jira_events"
echo "landing$SUF" > "$R/.landing"
cat > "$R/conf/spark-defaults.conf" <<CONF
spark.sql.warehouse.dir                       $R/spark-warehouse
spark.sql.catalogImplementation               hive
spark.hadoop.javax.jdo.option.ConnectionURL   jdbc:derby:;databaseName=$R/metastore_db;create=true
spark.driver.extraJavaOptions                 -Dderby.system.home=$R
CONF
for proj in pulse broken; do
  sed "s|__ROOT__|$R|g; s|__SUF__|$SUF|g" "$R/$proj/spark-pipeline.yml.template" > "$R/$proj/spark-pipeline.yml"
done
echo "bootstrapped for $R (landing$SUF)"
