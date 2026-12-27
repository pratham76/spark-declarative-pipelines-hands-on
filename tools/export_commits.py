"""Export a git repo's history as JSON-lines "arrival batches".

Usage: python tools/export_commits.py <repo> <out_dir> [--batches 4] [--since 2024-01-01]

Writes, for batch k = 1..N (oldest history first, so later batches look like "new data"):
  <out_dir>/commits/batch_k.jsonl      one commit per line
  <out_dir>/jira_events/batch_k.jsonl  synthetic issue-status change feed (for Auto CDC)

Only commit metadata is read, so a treeless clone is enough:
  git clone --bare --filter=tree:0 https://github.com/apache/spark.git spark.git
"""
import argparse
import json
import random
import re
import subprocess
from pathlib import Path

SEP = "\x1f"
JIRA = re.compile(r"SPARK-(\d+)")


def read_commits(repo, since):
    fmt = SEP.join(["%H", "%an", "%ae", "%aI", "%s"])
    cmd = ["git", "-C", repo, "log", "--no-merges", f"--format={fmt}"]
    if since:
        cmd.append(f"--since={since}")
    out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    rows = []
    for line in out.splitlines():
        sha, author, email, ts, subject = line.split(SEP, 4)
        rows.append({"sha": sha, "author": author, "email": email, "committed_at": ts, "subject": subject})
    rows.reverse()  # oldest first
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("repo")
    ap.add_argument("out_dir")
    ap.add_argument("--batches", type=int, default=4)
    ap.add_argument("--since", default=None)
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    random.seed(args.seed)
    commits = read_commits(args.repo, args.since)
    out = Path(args.out_dir)
    (out / "commits").mkdir(parents=True, exist_ok=True)
    (out / "jira_events").mkdir(parents=True, exist_ok=True)

    size = -(-len(commits) // args.batches)
    seq = 0
    reopen_pool = []
    for k in range(args.batches):
        chunk = commits[k * size:(k + 1) * size]
        with open(out / "commits" / f"batch_{k + 1}.jsonl", "w") as f:
            for c in chunk:
                f.write(json.dumps(c) + "\n")

        events = []
        for c in chunk:
            m = JIRA.search(c["subject"])
            if not m:
                continue
            jid = f"SPARK-{m.group(1)}"
            # Synthetic lifecycle: every issue is "In Progress" then "Resolved".
            seq += 1
            events.append({"jira_id": jid, "status": "In Progress", "seq": seq, "op": "UPSERT"})
            seq += 1
            events.append({"jira_id": jid, "status": "Resolved", "seq": seq, "op": "UPSERT"})
            reopen_pool.append(jid)
        # From batch 2 on: ~3% of earlier issues get reopened, ~1% are deleted (spam/dupes),
        # and a few events arrive out of order (lower seq than one already applied).
        if k > 0 and reopen_pool:
            for jid in random.sample(reopen_pool, max(1, len(reopen_pool) // 33)):
                seq += 1
                events.append({"jira_id": jid, "status": "Reopened", "seq": seq, "op": "UPSERT"})
            for jid in random.sample(reopen_pool, max(1, len(reopen_pool) // 100)):
                seq += 1
                events.append({"jira_id": jid, "status": "Deleted", "seq": seq, "op": "DELETE"})
            for jid in random.sample(reopen_pool, 3):
                events.append({"jira_id": jid, "status": "Stale-Update", "seq": 1, "op": "UPSERT"})
        with open(out / "jira_events" / f"batch_{k + 1}.jsonl", "w") as f:
            for e in events:
                f.write(json.dumps(e) + "\n")
        print(f"batch_{k + 1}: {len(chunk)} commits, {len(events)} events")


if __name__ == "__main__":
    main()
