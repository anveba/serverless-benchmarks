# Push the SQL parallel integration and evaluation

Use the existing SQL parallel branch. Two commits separate native SeBS support
from optional AWS evaluation helpers, overhead diagnostics and aggregate evidence.
No Git commands have been run by the assistant. These are whole-file scope lists,
not a verified diff against your branch: inspect staged changes in shared files.
The evaluation helpers reuse existing PostgreSQL pricing/cleanup utilities from
the prior integration; retain those existing dependencies on the branch.

First inspect your branch and index:

```bash
git status --short
git branch --show-current
git diff --cached --name-only
```

If unrelated files are already staged, resolve that staging before continuing.
Finish any pending merge/rebase first. Do not stage raw results, deployment caches,
credentials, generated cloud state, ZIPs or Parquet. The explicit aggregate copies
under `handoff/results/` are intended for review and contain no resource identities.
Do not use `git add .` or `git add -A`.

Commit native SeBS support:

```bash
git add --pathspec-from-file=handoff/SQL_PARALLEL_SEBS_FILES.txt
git diff --cached --check
git diff --cached --stat
git diff --cached
git commit -m "Integrate distributed SQL query execution into SeBS"
```

Commit the optional evaluation tools, handoff and aggregate results:

```bash
git add --pathspec-from-file=handoff/SQL_PARALLEL_EVALUATION_FILES.txt
git diff --cached --check
git diff --cached --stat
git diff --cached
git commit -m "Add AWS SQL scaling evaluation, cost evidence and handoff"
```

If a scope has no changes because it was already committed, skip that commit.
Lists do not capture deletions/renames discovered only through Git: inspect the
remaining status and account for any relevant changes before pushing. Resolve
unrelated hunks rather than including them because a shared file appears here.

Inspect and push the actual current branch:

```bash
git status --short
git log -2 --oneline
git push -u origin HEAD
```

`HEAD` avoids a nonexistent branch-name refspec. If the remote has diverged,
fetch and reconcile deliberately; do not force-push over other work. Cloud
resources have been removed; no deployment or experiment rerun is needed to push.
