# Flatten advisory git history

Advisory repos accumulate tens of thousands of first-parent commits, almost
all `[Konflux Release] new advisory for …` adds. This CLI (RELEASE-2949)
rewrites that history in a scratch clone: contiguous add-only runs become
`Flatten-Checkpoint:` commits, and HUM / ProdSec / docs updates are reparented
onto that shorter chain.

File contents and paths do not change (`git diff` against the pre-flatten
snapshot is empty). Paths are never rewritten.

This is a human-driven CLI, not a Tekton task. Each invocation runs one
subcommand (`status`, `backup`, `rewrite`, `push-topic`, `apply-main`,
`close-mrs`, `list-leftovers`). Follow the
`advisories-repo-flatten-history` SOP procedure.

```bash
python -m release_service_utils.scripts.flatten_advisory_history --help
```
