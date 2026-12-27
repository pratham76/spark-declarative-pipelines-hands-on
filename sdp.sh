#!/usr/bin/env bash
# Wrapper: ./sdp.sh [dry-run|run] [extra spark-pipelines args]   (PROJECT=broken ./sdp.sh dry-run)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
source "$ROOT/env.sh"
cd "$ROOT/${PROJECT:-pulse}"
spark-pipelines "$@" 2>&1 | grep -v "FutureWarning\|WARNING: Using incubator\|NativeCodeLoader\|log4j\|setLogLevel\|Setting default log\|CANNOT_MODIFY_STATIC_CONFIG\|HiveConf\|SessionState\|ResolveWriteToStream" \
  | awk '/^Traceback/{skip=1} /^pyspark\.errors\./{skip=0} !skip' \
  | sed 's/^pyspark\.errors\.exceptions\.connect\.//'
