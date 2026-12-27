#!/usr/bin/env bash
# Query pipeline output: ./sql.sh "SELECT * FROM pulse.top_authors LIMIT 10"
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
source "$ROOT/env.sh"
cd "$ROOT"
spark-sql -e "$1" 2>&1 | grep -v "WARN\|WARNING\|log4j\|setLogLevel\|FutureWarning\|Spark Web UI\|Spark master\|^$"
