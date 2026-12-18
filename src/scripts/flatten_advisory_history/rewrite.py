"""First-parent rewrite: squash add-runs into checkpoints, reparent updates."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from release_service_utils.helpers.logger import logger

from . import gitlabops, gitops
from .gitops import (
    CommitInfo,
    DirtyWorktreeError,
    FlattenError,
    ModeError,
    OctopusMergeError,
    REF_FIRST_SQUASHED_ADD,
    REF_PREVIEW,
    TreeMismatchError,
    UnexpectedAddError,
)

ADD_SUBJECT_PREFIX = "[Konflux Release] new advisory for"
MERGE_ADD_SUBJECT_RE = re.compile(
    r"^Merge branch 'konflux-advisory-.+-[0-9a-f]{12}' into 'main'$"
)
CHECKPOINT_SUBJECT = "[Konflux Release] flatten checkpoint"
CHECKPOINT_TRAILER = "Flatten-Checkpoint: true"

OpKind = Literal["checkpoint", "reuse", "rewrite"]


@dataclass
class PlannedOp:
    """One rewrite step (checkpoint, SHA reuse, or reparent)."""

    kind: OpKind
    commit: CommitInfo | None = None
    adds: tuple[CommitInfo, ...] = ()


@dataclass
class RewriteResult:
    """Outcome of a flatten rewrite."""

    preview_sha: str
    snapshot_sha: str
    first_squashed_add: str | None
    checkpoint_count: int
    reused_count: int
    rewritten_count: int
    squashed_add_count: int
    missing_mr_shas: tuple[str, ...] = ()
    commit_tree_count: int = 0
    log_count: int = 0
    cat_file_batch_count: int = 0


@dataclass
class PaperTrailConfig:
    """How rewrite looks up GitLab MRs for rewritten non-adds."""

    skip_lookup: bool = False
    host: str = ""
    token: str = ""
    project_id: int | str | None = None
    project_path: str = ""


@dataclass
class _WalkState:
    """Mutable walk state for planning."""

    ops: list[PlannedOp] = field(default_factory=list)
    buffer: list[CommitInfo] = field(default_factory=list)
    kept_tip: str | None = None
    first_squashed_add: str | None = None
    parent2_dates: dict[str, int] = field(default_factory=dict)


def is_ff_add_subject(subject: str) -> bool:
    """Return True when *subject* is a FF/rebase create-advisory add."""
    return subject.startswith(ADD_SUBJECT_PREFIX)


def is_merge_add_subject(subject: str) -> bool:
    """Return True when *subject* is a stage konflux-advisory merge."""
    return MERGE_ADD_SUBJECT_RE.match(subject) is not None


def looks_like_add(commit: CommitInfo) -> bool:
    """Return True when the subject/parent shape matches an advisory add."""
    if commit.parent_count == 1 and is_ff_add_subject(commit.subject):
        return True
    if commit.parent_count == 2 and is_merge_add_subject(commit.subject):
        return True
    return False


def is_add_only_diff(commit: CommitInfo) -> bool:
    """Return True when the first-parent name-status is all adds."""
    if not commit.name_status:
        return False
    return all(status == "A" for status, _path in commit.name_status)


def is_squashable_add(commit: CommitInfo) -> bool:
    """Return True when *commit* is a squashable add; abort on a fake add."""
    if commit.parent_count > 2:
        raise OctopusMergeError(
            f"octopus merge {commit.sha} has {commit.parent_count} parents"
        )
    if looks_like_add(commit):
        if not is_add_only_diff(commit):
            raise UnexpectedAddError(
                f"commit {commit.sha} looks like an advisory add but the "
                "first-parent diff is not add-only"
            )
        return True
    return False


def add_run_author_date(commit: CommitInfo, parent2_dates: dict[str, int]) -> int:
    """Return the checkpoint-dating timestamp for one add in a run."""
    if commit.parent_count == 2:
        parent2 = commit.parents[1]
        parent2_date = parent2_dates.get(parent2, commit.author_date)
        return min(commit.author_date, parent2_date)
    return commit.author_date


def is_checkpoint_commit(repo: Path, sha: str) -> bool:
    """Return True when *sha* is a generated flatten checkpoint commit."""
    result = gitops.run_git(repo, ["log", "-1", "--format=%s%n%n%b", sha])
    lines = (result.stdout or "").splitlines()
    if not lines or lines[0] != CHECKPOINT_SUBJECT:
        return False
    return CHECKPOINT_TRAILER in lines


def newest_checkpoint_sha(repo: Path, snapshot: str) -> str | None:
    """Return the newest Flatten-Checkpoint commit on first-parent of *snapshot*."""
    result = gitops.run_git(
        repo,
        [
            "log",
            "--first-parent",
            f"--grep={CHECKPOINT_TRAILER}",
            "--format=%H",
            snapshot,
        ],
    )
    for sha in (result.stdout or "").splitlines():
        sha = sha.strip()
        if sha and is_checkpoint_commit(repo, sha):
            return sha
    return None


def detect_mode(repo: Path, snapshot: str) -> str:
    """Return ``incremental`` when a checkpoint exists, else ``first``."""
    if newest_checkpoint_sha(repo, snapshot):
        return "incremental"
    return "first"


def resolve_mode(requested: str, detected: str) -> str:
    """Return the effective mode; ``auto`` follows *detected*."""
    if requested == "auto":
        return detected
    return requested


def checkpoint_message(adds: Sequence[CommitInfo], flattened_at: str) -> str:
    """Return the checkpoint commit message with trailers."""
    first = adds[0].sha
    last = adds[-1].sha
    count = len(adds)
    return (
        f"{CHECKPOINT_SUBJECT}\n\n"
        f"Squashed {count} consecutive add commits ({first}.. {last}).\n\n"
        f"{CHECKPOINT_TRAILER}\n"
        f"Squashed-Count: {count}\n"
        f"Flattened-At: {flattened_at}\n"
    )


def _flush_buffer(state: _WalkState) -> None:
    """Turn a non-empty add buffer into a checkpoint op."""
    if not state.buffer:
        return
    if state.first_squashed_add is None:
        state.first_squashed_add = state.buffer[0].sha
    state.ops.append(PlannedOp(kind="checkpoint", adds=tuple(state.buffer)))
    state.buffer = []
    # After a new checkpoint the next original parent cannot match kept_tip.
    state.kept_tip = f"__checkpoint_{len(state.ops)}__"


def plan_rewrite(
    commits: list[CommitInfo],
    *,
    start_kept_tip: str | None,
    parent2_dates: dict[str, int],
) -> tuple[list[PlannedOp], str | None]:
    """Plan checkpoint / reuse / rewrite ops for *commits* (oldest first)."""
    state = _WalkState(kept_tip=start_kept_tip, parent2_dates=parent2_dates)
    for commit in commits:
        if commit.parent_count > 2:
            raise OctopusMergeError(
                f"octopus merge {commit.sha} has {commit.parent_count} parents"
            )
        if is_squashable_add(commit):
            state.buffer.append(commit)
            continue
        _flush_buffer(state)
        first_parent = commit.first_parent
        if first_parent == state.kept_tip and commit.parent_count <= 1:
            state.ops.append(PlannedOp(kind="reuse", commit=commit))
            state.kept_tip = commit.sha
            continue
        state.ops.append(PlannedOp(kind="rewrite", commit=commit))
        state.kept_tip = f"__rewrite_{commit.sha}__"
    _flush_buffer(state)
    return state.ops, state.first_squashed_add


def _utc_now_stamp() -> str:
    """Return a wall-clock UTC timestamp for Flattened-At."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _lookup_iids(
    ops: list[PlannedOp],
    trail: PaperTrailConfig,
) -> tuple[dict[str, int | None], tuple[str, ...]]:
    """Return iid-or-None per rewritten SHA and the list of misses."""
    rewrite_shas = [op.commit.sha for op in ops if op.kind == "rewrite" and op.commit]
    if trail.skip_lookup or not rewrite_shas:
        return {sha: None for sha in rewrite_shas}, ()
    if not trail.host or not trail.token or trail.project_id is None:
        raise FlattenError("rewrite MR lookup requires GITLAB_TOKEN (or --skip-mr-lookup)")
    payloads = gitlabops.lookup_merge_requests_for_shas(
        host=trail.host,
        token=trail.token,
        project_id=trail.project_id,
        shas=rewrite_shas,
    )
    iids: dict[str, int | None] = {}
    misses: list[str] = []
    for sha in rewrite_shas:
        iid = gitlabops.iid_from_merge_requests(payloads.get(sha, []))
        iids[sha] = iid
        if iid is None:
            misses.append(sha)
            logger.warning(
                "no GitLab merge request for rewritten commit %s; "
                "writing Original-Commit only",
                sha,
            )
    return iids, tuple(misses)


def _apply_ops(
    repo: Path,
    ops: list[PlannedOp],
    *,
    start_kept_tip: str | None,
    parent2_dates: dict[str, int],
    trail: PaperTrailConfig,
    iids: dict[str, int | None],
    flattened_at: str,
) -> tuple[str, int, int, int, int, int]:
    """Create checkpoint/rewrite objects. Return preview SHA and counts."""
    kept_tip = start_kept_tip
    checkpoint_count = 0
    reused_count = 0
    rewritten_count = 0
    squashed_add_count = 0
    commit_tree_count = 0
    for op in ops:
        if op.kind == "checkpoint":
            adds = op.adds
            if not adds:
                continue
            author_date = min(add_run_author_date(c, parent2_dates) for c in adds)
            first = adds[0]
            parents = [kept_tip] if kept_tip else []
            kept_tip = gitops.commit_tree(
                repo,
                adds[-1].tree,
                parents=parents,
                author_name=first.author_name,
                author_email=first.author_email,
                author_date=author_date,
                message=checkpoint_message(adds, flattened_at),
            )
            commit_tree_count += 1
            checkpoint_count += 1
            squashed_add_count += len(adds)
            continue
        if op.kind == "reuse":
            assert op.commit is not None
            kept_tip = op.commit.sha
            reused_count += 1
            continue
        commit = op.commit
        assert commit is not None
        iid = iids.get(commit.sha)
        message = gitlabops.build_paper_trail_message(
            commit.subject,
            commit.body,
            old_sha=commit.sha,
            project_path=trail.project_path or None,
            iid=iid,
        )
        parents = [kept_tip] if kept_tip else []
        kept_tip = gitops.commit_tree(
            repo,
            commit.tree,
            parents=parents,
            author_name=commit.author_name,
            author_email=commit.author_email,
            author_date=commit.author_date,
            message=message,
        )
        commit_tree_count += 1
        rewritten_count += 1
    if kept_tip is None:
        raise FlattenError("rewrite produced no preview tip")
    return (
        kept_tip,
        checkpoint_count,
        reused_count,
        rewritten_count,
        squashed_add_count,
        commit_tree_count,
    )


def _verify_rewrite(
    repo: Path,
    snapshot_sha: str,
    preview_sha: str,
    first_squashed_add: str | None,
) -> None:
    """Assert tree identity and that rewritten preview did not reconnect old history.

    A kept merge that retained parent2 makes the first squashed add reachable
    and makes ``rev-list --count`` exceed first-parent size. Checking every
    squashed add is O(adds) git processes (~70k on first flatten); one
    ancestor probe plus two rev-list counts is enough.
    """
    diff = gitops.git_diff(repo, snapshot_sha, preview_sha)
    if diff.strip():
        raise TreeMismatchError(
            "git diff snapshot preview is not empty; aborting without moving refs"
        )
    if first_squashed_add and gitops.is_ancestor(repo, first_squashed_add, preview_sha):
        raise FlattenError(
            f"squashed add {first_squashed_add} is still an ancestor of preview; "
            "a kept merge probably reconnected old history"
        )
    all_count = gitops.rev_list_count(repo, preview_sha, first_parent=False)
    fp_count = gitops.rev_list_count(repo, preview_sha, first_parent=True)
    if all_count != fp_count:
        raise FlattenError(
            f"preview is not linear (rev-list {all_count} vs first-parent {fp_count}); "
            "a kept merge probably reconnected old history"
        )


def rewrite_history(
    repo: Path,
    *,
    snapshot_sha: str,
    start_kept_tip: str | None,
    trail: PaperTrailConfig,
    flattened_at: str | None = None,
) -> RewriteResult:
    """Flatten first-parent history through *snapshot_sha* onto preview."""
    if gitops.is_dirty(repo):
        raise DirtyWorktreeError("worktree is dirty; refuse to start rewrite")
    revision_range = f"{start_kept_tip}..{snapshot_sha}" if start_kept_tip else snapshot_sha
    commits = gitops.load_first_parent_history(repo, revision_range)
    type_b_parent2 = [
        c.parents[1]
        for c in commits
        if c.parent_count == 2 and is_merge_add_subject(c.subject)
    ]
    parent2_dates = gitops.author_dates_batch(repo, type_b_parent2)
    ops, first_squashed = plan_rewrite(
        commits,
        start_kept_tip=start_kept_tip,
        parent2_dates=parent2_dates,
    )
    iids, misses = _lookup_iids(ops, trail)
    stamp = flattened_at or _utc_now_stamp()
    (
        preview_sha,
        checkpoint_count,
        reused_count,
        rewritten_count,
        squashed_add_count,
        commit_tree_count,
    ) = _apply_ops(
        repo,
        ops,
        start_kept_tip=start_kept_tip,
        parent2_dates=parent2_dates,
        trail=trail,
        iids=iids,
        flattened_at=stamp,
    )
    _verify_rewrite(repo, snapshot_sha, preview_sha, first_squashed)
    gitops.update_ref(repo, REF_PREVIEW, preview_sha)
    if first_squashed:
        gitops.update_ref(repo, REF_FIRST_SQUASHED_ADD, first_squashed)
    else:
        gitops.delete_ref(repo, REF_FIRST_SQUASHED_ADD)
        logger.info("no squashed add this run; deleted %s if present", REF_FIRST_SQUASHED_ADD)
    if misses:
        logger.warning(
            "MR lookup misses (%s): %s",
            len(misses),
            ", ".join(misses),
        )
    logger.info(
        "rewrite complete: snapshot=%s preview=%s checkpoints=%s reused=%s "
        "rewritten=%s squashed_adds=%s first_squashed_add=%s",
        snapshot_sha,
        preview_sha,
        checkpoint_count,
        reused_count,
        rewritten_count,
        squashed_add_count,
        first_squashed or "(none)",
    )
    return RewriteResult(
        preview_sha=preview_sha,
        snapshot_sha=snapshot_sha,
        first_squashed_add=first_squashed,
        checkpoint_count=checkpoint_count,
        reused_count=reused_count,
        rewritten_count=rewritten_count,
        squashed_add_count=squashed_add_count,
        missing_mr_shas=misses,
        commit_tree_count=commit_tree_count,
        log_count=1,
        cat_file_batch_count=1 if type_b_parent2 else 0,
    )


def ensure_mode_allowed(
    *,
    resolved_mode: str,
    checkpoint_sha: str | None,
) -> None:
    """Refuse --mode first when a Flatten-Checkpoint already exists."""
    if resolved_mode == "first" and checkpoint_sha:
        raise ModeError(
            "Flatten-Checkpoint commit already exists; --mode first would reparent "
            "every update again. Use --mode auto (detected incremental)."
        )
