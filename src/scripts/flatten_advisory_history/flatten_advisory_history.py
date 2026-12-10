#!/usr/bin/env python3
"""Flatten advisory git history (RELEASE-2949).

Run this in a scratch clone, one subcommand at a time. Invoking the module
with no subcommand prints help and the intended order.
"""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from gitlab.exceptions import GitlabError

from release_service_utils.helpers.logger import logger
from release_service_utils.helpers.vcs import gitlab

from . import gitlabops, gitops, rewrite
from .gitops import (
    CherryPickError,
    FlattenError,
    LeaseFailureError,
    MissingRefError,
    ProtectionError,
    REF_CUTOVER_MAIN,
    REF_EXPECTED_MAIN,
    REF_FIRST_SQUASHED_ADD,
    REF_PREVIEW,
    REF_SNAPSHOT,
    TreeMismatchError,
)
from .rewrite import PaperTrailConfig

PROG = "flatten_advisory_history.py"
TOKEN_ENV = "GITLAB_TOKEN"
DEFAULT_SOURCE_REF = "origin/main"
CLOSE_COMMENT = (
    "Closing this merge request because advisory git history on main was "
    "rewritten. Recreate the MR from the new main if the work is still needed."
)
INTENDED_ORDER = """
GitLab API steps read GITLAB_TOKEN from the environment. Host and project
come from the origin remote on --repo.

Intended command order (follow the flatten SOP; the CLI does not change
branch protection or ping downstream teams):

  # HUMAN: confirm GitLab will accept a force-push to main
  status
  backup              # first run only; do not run on incremental
  rewrite             # first run: --mode first
  push-topic
  # HUMAN: enable Allowed to force push on main
  apply-main          # cherry-pick onto preview, then force-push main; -o ci.skip
  # HUMAN: confirm skip-ci; disable Allowed to force push
  close-mrs
  list-leftovers      # delete listed leftovers; keep archive/pre-flatten-*
  status
  list-leftovers      # should now be empty
  # HUMAN: ping downstream teams to delete/reclone (not git pull --ff-only)
""".strip()


def utc_now_stamp() -> str:
    """Return YYYY-MM-DDTHHMMSSZ in UTC (safe for git branch names)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")


def default_backup_branch() -> str:
    """Return the create-only archive branch name for this UTC second."""
    return f"archive/pre-flatten-{utc_now_stamp()}"


def default_topic_branch() -> str:
    """Return the create-only topic branch name for this UTC second."""
    return f"flatten/{utc_now_stamp()}"


@dataclass(frozen=True)
class GitlabAuth:
    """GitLab API host, token, and clone URL for flatten operations."""

    gitlab_host: str
    access_token: str
    git_repo: str


def gitlab_auth_from_args(args: argparse.Namespace) -> GitlabAuth | None:
    """Load GitLab auth from GITLAB_TOKEN and the origin URL on --repo.

    Return None when the token is unset so --skip-mr-lookup and list-leftovers can
    run without API access.
    """
    token = os.environ.get(TOKEN_ENV, "").strip()
    if not token:
        return None
    try:
        clone_url = gitops.remote_url(Path(args.repo))
    except subprocess.CalledProcessError as exc:
        raise FlattenError(f"{TOKEN_ENV} is set but --repo has no origin remote") from exc
    try:
        host = gitlabops.host_from_clone_url(clone_url)
    except ValueError as exc:
        raise FlattenError(f"origin URL is not a GitLab clone URL: {exc}") from exc
    return GitlabAuth(
        gitlab_host=host,
        access_token=token,
        git_repo=gitlabops.clone_url_without_userinfo(clone_url),
    )


def gitlab_client_from_args(args: argparse.Namespace) -> Any:
    """Return a python-gitlab client; require GITLAB_TOKEN and origin."""
    auth = gitlab_auth_from_args(args)
    if auth is None:
        raise FlattenError(
            f"{args.command} requires {TOKEN_ENV} and an origin remote on --repo"
        )
    return gitlab.client(auth.gitlab_host, auth.access_token), auth


def resolve_snapshot_sha(repo: Path, source_ref: str, *, create: bool) -> str:
    """Return the flatten snapshot SHA.

    Create it from *source_ref* only when missing. Never advance an existing
    snapshot.
    """
    if gitops.ref_exists(repo, REF_SNAPSHOT):
        return gitops.rev_parse(repo, REF_SNAPSHOT)
    if not create:
        raise MissingRefError(f"{REF_SNAPSHOT} is missing; run backup or rewrite to create it")
    try:
        sha = gitops.rev_parse(repo, source_ref)
    except subprocess.CalledProcessError as exc:
        raise FlattenError(
            f"cannot resolve --source-ref {source_ref}: {(exc.stderr or '').strip()}"
        ) from exc
    gitops.update_ref(repo, REF_SNAPSHOT, sha)
    logger.info("set %s to %s from %s", REF_SNAPSHOT, sha, source_ref)
    return sha


def ensure_expected_main_from_snapshot(repo: Path, snapshot_sha: str) -> None:
    """Initialize expected-main to *snapshot_sha* only when the ref is missing."""
    if gitops.ref_exists(repo, REF_EXPECTED_MAIN):
        return
    gitops.update_ref(repo, REF_EXPECTED_MAIN, snapshot_sha)
    logger.info("set %s to snapshot %s", REF_EXPECTED_MAIN, snapshot_sha)


def require_preview(repo: Path) -> str:
    """Return the preview SHA or raise."""
    if not gitops.ref_exists(repo, REF_PREVIEW):
        raise MissingRefError(f"{REF_PREVIEW} is missing; run rewrite first")
    return gitops.rev_parse(repo, REF_PREVIEW)


def paper_trail_from_args(args: argparse.Namespace) -> PaperTrailConfig:
    """Build paper-trail lookup config from CLI flags."""
    skip = bool(getattr(args, "skip_mr_lookup", False))
    if skip:
        return PaperTrailConfig(skip_lookup=True)
    auth = gitlab_auth_from_args(args)
    if auth is None:
        raise FlattenError(f"rewrite requires {TOKEN_ENV} or --skip-mr-lookup")
    client = gitlab.client(auth.gitlab_host, auth.access_token)
    project_path = gitlabops.project_path_from_clone_url(auth.git_repo)
    project = gitlab.get_project(client, project_path)
    return PaperTrailConfig(
        skip_lookup=False,
        host=auth.gitlab_host,
        token=auth.access_token,
        project_id=project.id,
        project_path=project_path,
    )


def cmd_status(args: argparse.Namespace) -> int:
    """Print flatten refs, detected mode, and counts. No writes."""
    repo = Path(args.repo)
    source_ref = args.source_ref

    def _sha(ref: str) -> str:
        if gitops.ref_exists(repo, ref):
            return gitops.rev_parse(repo, ref)
        return "(missing)"

    snapshot = _sha(REF_SNAPSHOT)
    preview = _sha(REF_PREVIEW)
    expected = _sha(REF_EXPECTED_MAIN)
    first_add = _sha(REF_FIRST_SQUASHED_ADD)
    origin_main = "(missing)"
    if gitops.ref_exists(repo, source_ref):
        origin_main = gitops.rev_parse(repo, source_ref)
    mode_tip = origin_main if origin_main != "(missing)" else snapshot
    detected = rewrite.detect_mode(repo, mode_tip) if mode_tip != "(missing)" else "first"
    logger.info("snapshot (%s): %s", REF_SNAPSHOT, snapshot)
    logger.info("preview (%s): %s", REF_PREVIEW, preview)
    logger.info("expected-main (%s): %s", REF_EXPECTED_MAIN, expected)
    logger.info("cutover-main (%s): %s", REF_CUTOVER_MAIN, _sha(REF_CUTOVER_MAIN))
    logger.info("first-squashed-add (%s): %s", REF_FIRST_SQUASHED_ADD, first_add)
    logger.info("source-ref %s: %s", source_ref, origin_main)
    logger.info(
        "detected mode: %s (requested %s; from %s)",
        detected,
        args.mode,
        source_ref if origin_main != "(missing)" else REF_SNAPSHOT,
    )
    if preview != "(missing)" and snapshot != "(missing)":
        preview_count = gitops.rev_list_count(repo, preview, first_parent=True)
        snapshot_count = gitops.rev_list_count(repo, snapshot, first_parent=True)
        diff_empty = not gitops.git_diff(repo, snapshot, preview).strip()
        logger.info("first-parent count snapshot=%s preview=%s", snapshot_count, preview_count)
        logger.info("git diff snapshot preview empty: %s", diff_empty)
        if not diff_empty:
            logger.info(
                "snapshot vs preview can differ after apply-main cherry-picked "
                "commits that landed after the snapshot"
            )
    if preview != "(missing)" and origin_main != "(missing)":
        origin_count = gitops.rev_list_count(repo, origin_main, first_parent=True)
        origin_preview_empty = not gitops.git_diff(repo, origin_main, preview).strip()
        ancestor = gitops.is_ancestor(repo, preview, origin_main)
        logger.info("first-parent count %s=%s", source_ref, origin_count)
        logger.info("git diff %s preview empty: %s", source_ref, origin_preview_empty)
        logger.info("preview ancestor of %s: %s", source_ref, ancestor)
    return 0


def cmd_backup(args: argparse.Namespace) -> int:
    """Archive the snapshot SHA to a create-only same-project branch."""
    repo = Path(args.repo)
    snapshot_sha = resolve_snapshot_sha(repo, args.source_ref, create=True)
    ensure_expected_main_from_snapshot(repo, snapshot_sha)
    branch = default_backup_branch()
    gitops.create_only_push(repo, source=REF_SNAPSHOT, branch=branch, ci_skip=True)
    logger.info("archived %s to origin %s", snapshot_sha, branch)
    return 0


def cmd_rewrite(args: argparse.Namespace) -> int:
    """Flatten first-parent history through the snapshot onto preview."""
    repo = Path(args.repo)
    if gitops.ref_exists(repo, REF_CUTOVER_MAIN):
        raise FlattenError(
            "this clone already published a cutover "
            f"({REF_CUTOVER_MAIN} exists). Start a new flatten from a fresh clone."
        )
    if gitops.ref_exists(repo, REF_SNAPSHOT):
        mode_tip = gitops.rev_parse(repo, REF_SNAPSHOT)
    else:
        try:
            mode_tip = gitops.rev_parse(repo, args.source_ref)
        except subprocess.CalledProcessError as exc:
            raise FlattenError(
                f"cannot resolve --source-ref {args.source_ref}: "
                f"{(exc.stderr or '').strip()}"
            ) from exc
    checkpoint = rewrite.newest_checkpoint_sha(repo, mode_tip)
    detected = "incremental" if checkpoint else "first"
    resolved = rewrite.resolve_mode(args.mode, detected)
    rewrite.ensure_mode_allowed(
        resolved_mode=resolved,
        checkpoint_sha=checkpoint,
    )
    snapshot_sha = resolve_snapshot_sha(repo, args.source_ref, create=True)
    ensure_expected_main_from_snapshot(repo, snapshot_sha)
    start_kept = checkpoint if resolved == "incremental" else None
    trail = paper_trail_from_args(args)
    result = rewrite.rewrite_history(
        repo,
        snapshot_sha=snapshot_sha,
        start_kept_tip=start_kept,
        trail=trail,
    )
    logger.info(
        "counts: checkpoints=%s reused=%s rewritten=%s squashed_adds=%s "
        "commit-tree=%s log=%s cat-file-batch=%s mr_misses=%s",
        result.checkpoint_count,
        result.reused_count,
        result.rewritten_count,
        result.squashed_add_count,
        result.commit_tree_count,
        result.log_count,
        result.cat_file_batch_count,
        len(result.missing_mr_shas),
    )
    return 0


def cmd_push_topic(args: argparse.Namespace) -> int:
    """Push refs/flatten/preview to an unprotected topic branch (create-only)."""
    repo = Path(args.repo)
    require_preview(repo)
    branch = default_topic_branch()
    gitops.create_only_push(repo, source=REF_PREVIEW, branch=branch, ci_skip=True)
    logger.info("pushed %s to origin %s", REF_PREVIEW, branch)
    return 0


def _amend_non_add_paper_trail(
    repo: Path,
    commit: gitops.CommitInfo,
    trail: PaperTrailConfig,
) -> None:
    """Append Original-Commit (and See merge request) on a cherry-picked non-add."""
    iid = None
    if not trail.skip_lookup:
        if not trail.host or not trail.token or trail.project_id is None:
            raise FlattenError(f"cherry-pick MR lookup requires {TOKEN_ENV}")
        mrs = gitlabops.list_commit_merge_requests(
            host=trail.host,
            token=trail.token,
            project_id=trail.project_id,
            sha=commit.sha,
        )
        iid = gitlabops.iid_from_merge_requests(mrs)
        if iid is None:
            logger.warning(
                "no GitLab merge request for cherry-picked commit %s; "
                "writing Original-Commit only",
                commit.sha,
            )
    message = gitlabops.build_paper_trail_message(
        commit.subject,
        commit.body,
        old_sha=commit.sha,
        project_path=trail.project_path or None,
        iid=iid,
    )
    gitops.amend_commit_message(
        repo,
        message,
        author_name=commit.author_name,
        author_email=commit.author_email,
        author_date=commit.author_date,
    )


def _cherry_pick(args: argparse.Namespace) -> int:
    """Replay first-parent expected-main..origin/main onto preview as-is.

    The already-applied old-main tip is ``refs/flatten/expected-main`` (snapshot
    when missing). A second run after a lease failure only picks commits that
    landed since the last successful cherry-pick. Never walk
    ``snapshot..origin/main`` after preview already has that window. After a
    successful apply-main (``refs/flatten/cutover-main`` exists), refuse rather
    than rewrite commits that already landed on the new main.
    """
    repo = Path(args.repo)
    if not gitops.ref_exists(repo, REF_SNAPSHOT):
        raise MissingRefError(f"{REF_SNAPSHOT} is missing")
    require_preview(repo)
    if gitops.is_dirty(repo):
        raise gitops.DirtyWorktreeError(
            "worktree is dirty; refuse to start cherry-pick. Inspect and abort "
            "any in-progress cherry-pick; do not skip or squash commits"
        )
    gitops.fetch_remote_ref(repo, "origin", "main")
    if gitops.ref_exists(repo, REF_CUTOVER_MAIN):
        raise FlattenError(
            "apply-main already published a cutover in this clone "
            f"({REF_CUTOVER_MAIN} exists). Do not re-run apply-main "
            "(that would rewrite commits that landed on the new main). "
            "Start a new flatten from a fresh clone."
        )
    snapshot_sha = gitops.rev_parse(repo, REF_SNAPSHOT)
    origin_main = gitops.rev_parse(repo, "origin/main")
    preview = gitops.rev_parse(repo, REF_PREVIEW)
    if origin_main == preview:
        raise FlattenError(
            "origin/main already equals preview; cutover is already published. "
            "Do not re-run apply-main in this clone."
        )
    if gitops.ref_exists(repo, REF_EXPECTED_MAIN):
        already_applied = gitops.rev_parse(repo, REF_EXPECTED_MAIN)
    else:
        already_applied = snapshot_sha
        gitops.update_ref(repo, REF_EXPECTED_MAIN, snapshot_sha)
        logger.info("set %s to snapshot %s", REF_EXPECTED_MAIN, snapshot_sha)
    if not gitops.is_first_parent_ancestor(repo, already_applied, origin_main):
        raise FlattenError(
            f"replay boundary {already_applied} is not on origin/main's "
            "first-parent chain; origin/main was replaced. Restore from "
            f"{REF_CUTOVER_MAIN} or start a fresh clone."
        )
    gitops.checkout_detached(repo, REF_PREVIEW)
    commits = gitops.load_first_parent_history(repo, f"{already_applied}..{origin_main}")
    if getattr(args, "skip_mr_lookup", False) or gitlab_auth_from_args(args) is None:
        trail = PaperTrailConfig(skip_lookup=True)
    else:
        trail = paper_trail_from_args(args)
    for commit in commits:
        mainline = 1 if commit.parent_count == 2 else None
        if commit.parent_count > 2:
            raise gitops.OctopusMergeError(f"octopus merge {commit.sha} in cherry-pick window")
        gitops.cherry_pick_commit(repo, commit.sha, mainline=mainline)
        if not rewrite.is_squashable_add(commit):
            _amend_non_add_paper_trail(repo, commit, trail)
    head = gitops.rev_parse(repo, "HEAD")
    diff = gitops.git_diff(repo, "origin/main", "HEAD")
    if diff.strip():
        raise TreeMismatchError(
            "git diff origin/main HEAD is not empty after cherry-pick; "
            "inspect the worktree and do not drop commits"
        )
    gitops.update_ref(repo, REF_PREVIEW, head)
    gitops.update_ref(repo, REF_EXPECTED_MAIN, origin_main)
    preview_count = gitops.rev_list_count(repo, head, first_parent=True)
    logger.info(
        "cherry-pick complete: preview=%s expected-main=%s picks=%s "
        "git diff origin/main HEAD empty=true first-parent-count=%s",
        head,
        origin_main,
        len(commits),
        preview_count,
    )
    return 0


def cmd_apply_main(args: argparse.Namespace) -> int:
    """Cherry-pick onto preview, then force-push main.

    Does not retry a lease failure. Re-run this subcommand; cherry-pick only
    walks commits that landed after the last expected-main.
    """
    _cherry_pick(args)
    _push_main(args)
    return 0


def _push_main(args: argparse.Namespace) -> int:
    """Force-with-lease preview onto main with ci.skip.

    After a successful push, set ``refs/flatten/expected-main`` to the preview
    SHA (the new ``main``). The lease SHA is the pre-push ``origin/main``; leaving
    it there makes a later cherry-pick walk unrelated history. The first successful
    push also records that lease SHA on ``refs/flatten/cutover-main`` for undo.
    """
    repo = Path(args.repo)
    preview = require_preview(repo)
    if not gitops.ref_exists(repo, REF_EXPECTED_MAIN):
        raise MissingRefError(
            f"{REF_EXPECTED_MAIN} is missing; run backup/rewrite/apply-main first"
        )
    expected = gitops.rev_parse(repo, REF_EXPECTED_MAIN)
    gitops.force_lease_push_ci_skip(
        repo,
        source=REF_PREVIEW,
        dest_branch="main",
        expected=expected,
    )
    if not gitops.ref_exists(repo, REF_CUTOVER_MAIN):
        gitops.update_ref(repo, REF_CUTOVER_MAIN, expected)
        logger.info("set %s to cutover %s (restore old main)", REF_CUTOVER_MAIN, expected)
    gitops.update_ref(repo, REF_EXPECTED_MAIN, preview)
    logger.info("pushed %s to origin main (ci.skip, lease %s)", REF_PREVIEW, expected)
    logger.info("set %s to pushed main %s", REF_EXPECTED_MAIN, preview)
    logger.info(
        "required: confirm GitLab created no pipeline for this SHA. Identical "
        "trees do not make skip-ci optional."
    )
    return 0


def should_close_merge_request(
    *,
    source_sha: str | None,
    repo: Path,
    new_main: str,
) -> bool:
    """Return True when ancestry says this MR is stale and should close.

    The caller must put *source_sha* in *repo* first. Keep if it is a descendant
    of *new_main*. Close if it is present and not a descendant.
    """
    in_clone = bool(source_sha) and gitops.sha_exists(repo, source_sha)
    if in_clone and gitops.is_ancestor(repo, new_main, source_sha):
        return False
    return True


def require_published_preview(repo: Path) -> str:
    """Return the preview SHA after confirming apply-main published it.

    Fetch origin, require ``refs/flatten/cutover-main``, and require preview to
    be an ancestor of ``origin/main``. A local preview alone is not enough.
    """
    try:
        gitops.fetch_prune(repo)
    except subprocess.CalledProcessError as exc:
        raise FlattenError(
            f"close-mrs could not fetch origin: {(exc.stderr or '').strip()}"
        ) from exc
    if not gitops.ref_exists(repo, REF_PREVIEW):
        raise MissingRefError(f"{REF_PREVIEW} is missing; run rewrite first")
    if not gitops.ref_exists(repo, REF_CUTOVER_MAIN):
        raise FlattenError(
            "close-mrs requires a successful apply-main in this clone "
            f"({REF_CUTOVER_MAIN} is missing)"
        )
    preview = gitops.rev_parse(repo, REF_PREVIEW)
    try:
        origin_main = gitops.rev_parse(repo, DEFAULT_SOURCE_REF)
    except subprocess.CalledProcessError as exc:
        raise FlattenError(
            f"close-mrs cannot resolve {DEFAULT_SOURCE_REF} after fetch"
        ) from exc
    if not gitops.is_ancestor(repo, preview, origin_main):
        raise FlattenError(
            f"{REF_PREVIEW} is not an ancestor of {DEFAULT_SOURCE_REF}; "
            "this preview was not published or has been replaced. "
            "Do not close MRs against an unpublished rewrite."
        )
    return preview


def ensure_merge_request_sha(repo: Path, source_sha: str | None, *, iid: object) -> bool:
    """Return True when *source_sha* is in *repo*, fetching origin if needed.

    Try the SHA, then GitLab's ``refs/merge-requests/<iid>/head``. If the fetched
    tip does not match the API SHA, leave the MR untouched.
    """
    if not source_sha:
        return False
    if gitops.sha_exists(repo, source_sha):
        return True
    gitops.try_fetch_ref(repo, "origin", source_sha)
    if gitops.sha_exists(repo, source_sha):
        return True
    if iid is None or iid == "?":
        return False
    if not gitops.try_fetch_ref(repo, "origin", f"refs/merge-requests/{iid}/head"):
        return False
    try:
        fetched = gitops.rev_parse(repo, "FETCH_HEAD")
    except subprocess.CalledProcessError:
        return False
    if fetched != source_sha:
        logger.warning(
            "merge request !%s head %s does not match API SHA %s; leaving it open",
            iid,
            fetched,
            source_sha,
        )
        return False
    return gitops.sha_exists(repo, source_sha)


def _same_project_source(project: Any, merge_request: Any) -> bool:
    """Return True when the MR source branch lives on *project*."""
    source_project_id = getattr(merge_request, "source_project_id", None)
    project_id = getattr(project, "id", None)
    return (
        source_project_id is not None
        and project_id is not None
        and source_project_id == project_id
    )


def cmd_close_mrs(args: argparse.Namespace) -> int:
    """Close pre-flatten open MRs targeting main; delete their source branches."""
    repo = Path(args.repo)
    new_main = require_published_preview(repo)
    client, auth = gitlab_client_from_args(args)
    project_path = gitlabops.project_path_from_clone_url(auth.git_repo)
    project = gitlab.get_project(client, project_path)
    closed_deleted: list[str] = []
    closed_kept: list[str] = []
    kept_open: list[str] = []
    skipped: list[str] = []
    merge_requests = list(gitlab.iter_open_merge_requests(project))
    for merge_request in merge_requests:
        target = getattr(merge_request, "target_branch", "") or ""
        if target != gitlab.DEFAULT_BRANCH:
            continue
        iid = getattr(merge_request, "iid", "?")
        source_branch = getattr(merge_request, "source_branch", "") or ""
        source_sha = getattr(merge_request, "sha", None)
        if not ensure_merge_request_sha(repo, source_sha, iid=iid):
            logger.info(
                "leaving merge request !%s open: source SHA %s is not in this clone",
                iid,
                source_sha or "(missing)",
            )
            skipped.append(f"!{iid} {source_branch}")
            continue
        close = should_close_merge_request(
            source_sha=source_sha,
            repo=repo,
            new_main=new_main,
        )
        if not close:
            kept_open.append(f"!{iid} {source_branch}")
            continue
        try:
            merge_request.notes.create({"body": CLOSE_COMMENT})
        except Exception:
            logger.exception("failed to comment on merge request %s", iid)
        gitlab.close_merge_request(merge_request)
        if source_branch and _same_project_source(project, merge_request):
            try:
                gitlab.delete_remote_branch(client, project_path, source_branch)
                closed_deleted.append(f"!{iid} {source_branch}")
            except GitlabError:
                logger.exception("failed to delete source branch %s", source_branch)
                closed_kept.append(f"!{iid} {source_branch}")
        else:
            if source_branch:
                logger.info(
                    "closed !%s without deleting branch %s "
                    "(fork or unknown source project)",
                    iid,
                    source_branch,
                )
            closed_kept.append(f"!{iid} {source_branch}")
    logger.info("closed and deleted source branches: %s", closed_deleted or "(none)")
    logger.info("closed and kept source branches: %s", closed_kept or "(none)")
    logger.info("kept open (descendant of new main): %s", kept_open or "(none)")
    logger.info("left open (source SHA not in clone): %s", skipped or "(none)")
    return 0


def _leftover_branch_name(name: str) -> str | None:
    """Return a remote branch name to delete, or None to keep it."""
    stripped = name.removeprefix("origin/")
    if stripped == "main":
        return None
    if stripped.startswith("archive/pre-flatten-"):
        return None
    return stripped


def _leftover_tag_name(ref: str) -> str:
    """Return a short tag name from a ``git ls-remote --tags`` ref."""
    return ref.removesuffix("^{}").removeprefix("refs/tags/")


def _format_leftover_names(names: list[str]) -> str:
    """Return leftover names space-separated for logs."""
    return " ".join(names) if names else "(none)"


def leftover_delete_command(repo: Path, branches: list[str], tags: list[str]) -> str:
    """Return a POSIX ``git push --delete`` line for leftover refs."""
    argv = ["git", "-C", str(repo), "push", "origin", "--delete", "--"]
    argv.extend(f"refs/heads/{name}" for name in branches)
    argv.extend(f"refs/tags/{name}" for name in tags)
    return shlex.join(argv)


def cmd_list_leftovers(args: argparse.Namespace) -> int:
    """Print leftover remote branches and tags to delete."""
    repo = Path(args.repo)
    gitops.fetch_prune(repo)
    logger.info("fetched and pruned origin")
    live_heads = set(gitops.ls_remote_heads(repo))
    leftover_branches: list[str] = []
    leftover_tags: list[str] = []
    for name in gitops.ls_remote_heads(repo, "flatten/*"):
        short = _leftover_branch_name(name)
        if short:
            leftover_branches.append(short)
    if not gitops.ref_exists(repo, REF_FIRST_SQUASHED_ADD):
        logger.info(
            "no squashed add this run (%s missing); leftover branches are flatten/* only",
            REF_FIRST_SQUASHED_ADD,
        )
    else:
        first_add = gitops.rev_parse(repo, REF_FIRST_SQUASHED_ADD)
        logger.info("leftover SHA (first-squashed-add): %s", first_add)
        for name in gitops.remote_branches_containing(repo, first_add):
            short = _leftover_branch_name(name)
            if short and short in live_heads:
                leftover_branches.append(short)
        for sha, ref in gitops.ls_remote_tags(repo):
            peeled = sha
            tag_name = _leftover_tag_name(ref)
            if gitops.sha_exists(repo, peeled) and gitops.is_ancestor(repo, first_add, peeled):
                leftover_tags.append(tag_name)
    leftover_branches = list(dict.fromkeys(leftover_branches))
    leftover_tags = list(dict.fromkeys(leftover_tags))
    logger.info(
        "leftover branches (delete these on origin; do not delete local "
        "refs/flatten/*): %s",
        _format_leftover_names(leftover_branches),
    )
    logger.info(
        "leftover tags (delete these on origin): %s",
        _format_leftover_names(leftover_tags),
    )
    if leftover_branches or leftover_tags:
        logger.info(
            "copy-paste delete: %s",
            leftover_delete_command(repo, leftover_branches, leftover_tags),
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Build the flatten CLI parser."""
    parser = argparse.ArgumentParser(
        prog=PROG,
        description=__doc__,
        epilog=INTENDED_ORDER,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--repo", type=Path, help="Scratch clone of the advisory repo")
    parser.add_argument(
        "--source-ref",
        default=DEFAULT_SOURCE_REF,
        help=f"Tip to flatten (default {DEFAULT_SOURCE_REF})",
    )
    parser.add_argument(
        "--mode",
        choices=("auto", "first"),
        default="auto",
        help="auto follows detected mode for rewrite start; first rewrites from the root",
    )
    sub = parser.add_subparsers(dest="command")

    sub.add_parser("status", help="Print flatten refs and detected mode (no writes)")
    sub.add_parser("backup", help="Create-only push of the snapshot to archive/*")
    rew = sub.add_parser("rewrite", help="Flatten first-parent history through snapshot")
    rew.add_argument(
        "--skip-mr-lookup",
        action="store_true",
        help="Dry-run without a token; Original-Commit only",
    )
    sub.add_parser("push-topic", help="Create-only push of preview to flatten/*")
    apply_main = sub.add_parser(
        "apply-main",
        help="Cherry-pick onto preview, force-push main",
    )
    apply_main.add_argument("--skip-mr-lookup", action="store_true")
    sub.add_parser("close-mrs", help="Close stale open MRs targeting main")
    sub.add_parser("list-leftovers", help="Print leftover branches/tags to delete")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Parse CLI flags and run one flatten subcommand."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 0
    if args.repo is None:
        parser.error("--repo is required")
    commands = {
        "status": cmd_status,
        "backup": cmd_backup,
        "rewrite": cmd_rewrite,
        "push-topic": cmd_push_topic,
        "apply-main": cmd_apply_main,
        "close-mrs": cmd_close_mrs,
        "list-leftovers": cmd_list_leftovers,
    }
    try:
        return commands[args.command](args)
    except (LeaseFailureError, ProtectionError, CherryPickError, TreeMismatchError) as exc:
        logger.error("%s", exc)
        return 1
    except FlattenError as exc:
        logger.error("%s", exc)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
