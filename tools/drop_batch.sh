#!/usr/bin/env bash
# Usage: tools/drop_batch.sh N   -> "land" batch N into data/ (simulates new files arriving)
set -euo pipefail
cd "$(dirname "$0")/.."
n="${1:?batch number}"
L="$(cat .landing 2>/dev/null || echo landing)"
cp "staging/commits/batch_${n}.jsonl" $L/commits/
cp "staging/jira_events/batch_${n}.jsonl" $L/jira_events/
echo "landed batch ${n}: $(wc -l < $L/commits/batch_${n}.jsonl) commits, $(wc -l < $L/jira_events/batch_${n}.jsonl) events"
