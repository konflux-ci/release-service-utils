#!/usr/bin/env python3
"""Close stale Konflux advisory merge requests and delete leftover branches.

Uses the GitLab REST API and does not clone the advisory repositories.

Selection:

* Open same-project MRs whose source branch matches create-advisory naming
  (``konflux-advisory-{origin}-{12-hex}``) and whose title starts with
  ``[Konflux Release] new advisory for``. Fork MRs are skipped: their
  ``source_branch`` is only a name, and deleting it would hit the target repo.
* Age is taken from ``created_at``. Comments, pipelines, and merge-status
  refreshes must not reset the 48h clock on abandoned conflicted MRs.
* After closing those MRs, delete their source branches. Closing does not
  remove the branch; GitLab only does that on merge. A live lookup skips the
  delete when another open MR still uses the branch.
* Sweep leftover branches with that same name shape and no open MR whose last
  commit is older than the same threshold. The leftover list is re-checked
  against GitLab immediately before delete so a request opened during the
  run does not lose its source branch. Claim-only branches are skipped:
  ``create-advisory`` pushes the branch at ``main`` before it has advisory
  commits, so the tip date is ``main``'s and can look stale while the
  pipeline is in flight. A claim stays claim-only after ``main`` moves
  (the tip is still an ancestor of ``main``); those are skipped too.

Per-item failures are logged and counted; one 403 does not abort the run
or fail the process. Already-closed MRs and already-deleted branches
(HTTP 404) count as success.
"""

from __future__ import annotations

import argparse
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from gitlab.exceptions import GitlabError

from release_service_utils.helpers import authentication
from release_service_utils.helpers.logger import logger
from release_service_utils.helpers.vcs import gitlab

PROG = "cleanup_stale_advisory_mrs.py"
BRANCH_PREFIX = "konflux-advisory-"
# create-advisory: f"{prefix}{safe_origin}-{sha256(...)[:12]}"
BRANCH_DIGEST_RE = r"[0-9a-f]{12}"
TITLE_PREFIX = "[Konflux Release] new advisory for"
DEFAULT_STALE_HOURS = 48.0
DEFAULT_CA_CERT_PATH = "/mnt/trusted-ca/ca-bundle.crt"
NEVER_DELETE_BRANCHES = frozenset({gitlab.DEFAULT_BRANCH, "master"})


@dataclass
class CleanupStats:
    """Counts accumulated across one or more GitLab repositories."""

    scanned_mrs: int = 0
    closed_mrs: int = 0
    deleted_branches: int = 0
    skipped_mrs: int = 0
    skipped_branches: int = 0
    errors: int = 0

    def add(self, other: CleanupStats) -> None:
        """Add *other* into this instance."""
        self.scanned_mrs += other.scanned_mrs
        self.closed_mrs += other.closed_mrs
        self.deleted_branches += other.deleted_branches
        self.skipped_mrs += other.skipped_mrs
        self.skipped_branches += other.skipped_branches
        self.errors += other.errors


@dataclass
class CleanupConfig:
    """Runtime options for one cleanup pass."""

    stale_before: datetime
    stale_hours: float
    dry_run: bool
    comment: bool
    max_close: int
    branch_prefix: str = BRANCH_PREFIX
    title_prefix: str = TITLE_PREFIX
    never_delete: frozenset[str] = NEVER_DELETE_BRANCHES


def compile_branch_pattern(prefix: str) -> re.Pattern[str]:
    """Return a regex matching create-advisory source branches for *prefix*.

    create-advisory names branches ``{prefix}{safe_origin}-{12-hex}``.
    """
    return re.compile(rf"^{re.escape(prefix)}.+-{BRANCH_DIGEST_RE}$")


def is_bot_advisory_branch(name: str, prefix: str) -> bool:
    """Return True when *name* matches create-advisory's branch naming."""
    if not name:
        return False
    return compile_branch_pattern(prefix).fullmatch(name) is not None


def parse_gitlab_datetime(value: str) -> datetime:
    """Parse a GitLab ISO-8601 timestamp into an aware UTC datetime."""
    text = value.strip()
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def is_older_than(timestamp: str, stale_before: datetime) -> bool:
    """Return True when *timestamp* is strictly before *stale_before*."""
    return parse_gitlab_datetime(timestamp) < stale_before


def close_comment_body(stale_hours: float) -> str:
    """Return the note posted on an MR after it is closed."""
    hours = int(stale_hours) if stale_hours == int(stale_hours) else stale_hours
    return (
        f"Closing this merge request because it has been stale for more than "
        f"{hours} hours. The source branch will be deleted."
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI flags."""
    parser = argparse.ArgumentParser(prog=PROG, description=__doc__)
    parser.add_argument(
        "--secret-mount",
        action="append",
        dest="secret_mounts",
        metavar="PATH",
        required=True,
        type=Path,
        help="Mounted create-advisory secret directory (repeat for each repo)",
    )
    parser.add_argument(
        "--stale-after-hours",
        type=float,
        default=DEFAULT_STALE_HOURS,
        metavar="HOURS",
        help=(
            "Close MRs whose created_at is older than this "
            f"(default {DEFAULT_STALE_HOURS:g})"
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log matching MRs and branches without closing or deleting",
    )
    parser.add_argument(
        "--max-close",
        type=int,
        default=0,
        metavar="N",
        help="Stop after closing this many MRs (0 = unlimited)",
    )
    parser.add_argument(
        "--branch-prefix",
        default=BRANCH_PREFIX,
        help=(
            "Only touch source branches with this prefix and a 12-hex digest "
            f"suffix (default {BRANCH_PREFIX})"
        ),
    )
    parser.add_argument(
        "--title-prefix",
        default=TITLE_PREFIX,
        help="Only close MRs whose title starts with this prefix",
    )
    parser.add_argument(
        "--comment",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Comment on the MR after closing (default: true)",
    )
    args = parser.parse_args(argv)
    if args.stale_after_hours <= 0:
        parser.error("--stale-after-hours must be greater than zero")
    if args.max_close < 0:
        parser.error("--max-close must be zero or greater")
    if not args.branch_prefix:
        parser.error("--branch-prefix must not be empty")
    if not args.title_prefix:
        parser.error("--title-prefix must not be empty")
    return args


def _display_url(merge_request: Any) -> str:
    """Return a log-friendly URL for *merge_request*."""
    return getattr(merge_request, "web_url", None) or str(getattr(merge_request, "iid", "?"))


def _source_branch(merge_request: Any) -> str:
    """Return the MR source branch name, or empty string."""
    return getattr(merge_request, "source_branch", "") or ""


def _gitlab_int_id(value: Any) -> int | None:
    """Return *value* as an int id, or None when it is missing or invalid."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _is_same_project_merge_request(merge_request: Any) -> bool:
    """Return True when *merge_request* is not from a fork.

    ``source_branch`` is only a name. Deleting it on the target repo would
    remove an unrelated branch when a fork MR reused that name. Missing
    project ids fail closed.
    """
    source = _gitlab_int_id(getattr(merge_request, "source_project_id", None))
    target = _gitlab_int_id(getattr(merge_request, "target_project_id", None))
    if source is None or target is None:
        return False
    return source == target


def _branch_name(branch: Any) -> str:
    """Return the GitLab branch name, or empty string."""
    return getattr(branch, "name", "") or ""


def _commit_field(commit: Any, *names: str) -> str | None:
    """Return the first non-empty named field from a GitLab commit object."""
    if commit is None:
        return None
    for name in names:
        if isinstance(commit, dict):
            value = commit.get(name)
        else:
            value = getattr(commit, name, None)
        if value:
            return str(value)
    return None


def _branch_committed_at(branch: Any) -> str | None:
    """Return the branch tip commit timestamp, if GitLab reported one."""
    return _commit_field(getattr(branch, "commit", None), "committed_date", "authored_date")


def _branch_commit_sha(branch: Any) -> str | None:
    """Return the branch tip commit SHA, if GitLab reported one."""
    return _commit_field(getattr(branch, "commit", None), "id")


def _default_branch_name(project: Any) -> str:
    """Return GitLab's default branch name, falling back to ``main``."""
    name = getattr(project, "default_branch", None)
    if isinstance(name, str) and name:
        return name
    return gitlab.DEFAULT_BRANCH


def _default_branch_sha(project: Any, branch_name: str) -> str | None:
    """Return the SHA of *project*'s default branch tip."""
    try:
        return _branch_commit_sha(project.branches.get(branch_name))
    except Exception:
        logger.exception("failed to load default branch %s", branch_name)
        return None


def _is_claim_only_branch(
    project: Any, tip_sha: str, default_sha: str, default_branch: str
) -> bool:
    """Return True when *tip_sha* is on *default_branch* (a create-advisory claim).

    Equality with the current default tip is the cheap path. After ``main``
    advances, GitLab merge-base still reports the old tip as an ancestor.
    Comparison failures skip the branch (fail closed) rather than delete it.
    """
    if tip_sha.lower() == default_sha.lower():
        return True
    try:
        return gitlab.commit_is_ancestor_of(project, tip_sha, default_branch)
    except Exception:
        logger.exception(
            "failed to compare commit %s to %s; treating as claim-only",
            tip_sha,
            default_branch,
        )
        return True


def _delete_branch(
    gitlab_client: Any,
    repository: str,
    branch: str,
    *,
    dry_run: bool,
    never_delete: frozenset[str],
) -> bool:
    """Delete *branch*; return True when it is gone or already absent.

    A 404 is success (another cleaner already deleted it). Protected-branch
    403s and other errors return False after logging so the rest of the run
    continues. ``main`` is never deleted.
    """
    if branch in never_delete or not branch:
        logger.error("refusing to delete branch %r", branch)
        return False
    if dry_run:
        logger.info("dry-run: would delete branch %s", branch)
        return True
    try:
        gitlab.delete_remote_branch(gitlab_client, repository, branch)
    except GitlabError as exc:
        if gitlab.is_not_found_error(exc):
            logger.info("branch %s already deleted", branch)
            return True
        logger.exception("failed to delete branch %s", branch)
        return False
    except Exception:
        logger.exception("failed to delete branch %s", branch)
        return False
    logger.info("deleted branch %s", branch)
    return True


def _retain_branch_if_open_mr(
    gitlab_client: Any,
    repository: str,
    branch: str,
    stats: CleanupStats,
) -> bool:
    """Return True when *branch* must not be deleted.

    create-advisory can open or join an MR on a leftover branch after this
    run listed merge requests. Lookup failures skip the delete (fail closed).
    """
    try:
        found = gitlab.find_open_merge_request_by_source_branch(
            gitlab_client, repository, branch
        )
    except Exception:
        logger.exception(
            "failed to look up open merge requests for branch %s; skipping delete",
            branch,
        )
        stats.errors += 1
        return True
    if found is None or not _is_same_project_merge_request(found):
        return False
    logger.info(
        "skipping delete of branch %s: still used by %s",
        branch,
        _display_url(found),
    )
    stats.skipped_branches += 1
    return True


def _close_stale_merge_request(
    gitlab_client: Any,
    repository: str,
    merge_request: Any,
    config: CleanupConfig,
    stats: CleanupStats,
) -> tuple[bool, bool | None]:
    """Close *merge_request* and delete its source branch.

    Returns ``(closed, branch_deleted)``. ``branch_deleted`` is True when
    deleted, False when the delete failed, and None when the branch was
    retained because an open MR still uses it or the live lookup failed.
    Close failures skip the branch delete so a still-open MR does not lose
    its source branch.
    """
    url = _display_url(merge_request)
    source_branch = _source_branch(merge_request)
    if config.dry_run:
        logger.info("dry-run: would close %s (branch %s)", url, source_branch)
        return True, True

    try:
        gitlab.close_merge_request(merge_request)
    except GitlabError as exc:
        if gitlab.is_not_found_error(exc):
            logger.info("merge request %s already gone", url)
        else:
            logger.exception("failed to close merge request %s", url)
            return False, False
    except Exception:
        logger.exception("failed to close merge request %s", url)
        return False, False
    logger.info("closed merge request %s", url)

    if config.comment:
        try:
            gitlab.add_merge_request_note(
                merge_request, close_comment_body(config.stale_hours)
            )
        except Exception:
            logger.exception("failed to comment on closed merge request %s", url)

    if _retain_branch_if_open_mr(gitlab_client, repository, source_branch, stats):
        return True, None

    deleted = _delete_branch(
        gitlab_client,
        repository,
        source_branch,
        dry_run=False,
        never_delete=config.never_delete,
    )
    return True, deleted


def _is_bot_advisory_mr(merge_request: Any, config: CleanupConfig) -> bool:
    """Return True when *merge_request* looks like a create-advisory MR."""
    source_branch = _source_branch(merge_request)
    title = getattr(merge_request, "title", "") or ""
    if not is_bot_advisory_branch(source_branch, config.branch_prefix):
        if source_branch.startswith(config.branch_prefix):
            logger.info(
                "skipping %s: source branch %r is not a create-advisory name",
                _display_url(merge_request),
                source_branch,
            )
        return False
    if config.title_prefix and not title.startswith(config.title_prefix):
        logger.info(
            "skipping %s: title %r does not start with %r",
            _display_url(merge_request),
            title,
            config.title_prefix,
        )
        return False
    if not _is_same_project_merge_request(merge_request):
        logger.info(
            "skipping %s: source is a fork; not deleting %r on the target",
            _display_url(merge_request),
            source_branch,
        )
        return False
    return True


def _load_project(gitlab_client: Any, repository: str, stats: CleanupStats) -> Any | None:
    """Return the GitLab project, or None after recording a load error."""
    try:
        return gitlab.get_project(gitlab_client, repository)
    except Exception:
        logger.exception("failed to load GitLab project %s", repository)
        stats.errors += 1
        return None


def _timestamp_is_stale(timestamp: str, stale_before: datetime) -> bool | None:
    """Return whether *timestamp* is stale, or None if it cannot be parsed."""
    try:
        return is_older_than(timestamp, stale_before)
    except (TypeError, ValueError):
        return None


def _collect_stale_merge_requests(
    merge_requests: list[Any], config: CleanupConfig, stats: CleanupStats
) -> tuple[set[str], list[Any]]:
    """Classify open MRs into advisory branches and stale bot MRs.

    Every same-project create-advisory source branch is recorded so leftover
    sweep will not delete a branch that still has an open MR. Fork MRs are
    ignored: their source branch lives in the fork. Only MRs that match
    branch, title, and same-project filters are age-checked.
    """
    open_advisory_branches: set[str] = set()
    stale_mrs: list[Any] = []
    for merge_request in merge_requests:
        source_branch = _source_branch(merge_request)
        if is_bot_advisory_branch(
            source_branch, config.branch_prefix
        ) and _is_same_project_merge_request(merge_request):
            open_advisory_branches.add(source_branch)
        if not _is_bot_advisory_mr(merge_request, config):
            continue
        stats.scanned_mrs += 1
        created_at = getattr(merge_request, "created_at", None) or ""
        stale = _timestamp_is_stale(str(created_at), config.stale_before)
        if stale is None:
            logger.warning(
                "skipping %s: unparseable created_at %r",
                _display_url(merge_request),
                created_at,
            )
            stats.skipped_mrs += 1
            continue
        if not stale:
            stats.skipped_mrs += 1
            continue
        stale_mrs.append(merge_request)
    return open_advisory_branches, stale_mrs


def _close_collected_merge_requests(
    gitlab_client: Any,
    repository: str,
    stale_mrs: list[Any],
    config: CleanupConfig,
    stats: CleanupStats,
    open_advisory_branches: set[str],
) -> set[str]:
    """Close *stale_mrs* up to ``max_close``. Return deleted source branches."""
    handled_branches: set[str] = set()
    for index, merge_request in enumerate(stale_mrs):
        if config.max_close and stats.closed_mrs >= config.max_close:
            remaining = len(stale_mrs) - index
            logger.info(
                "reached --max-close=%s; skipping %s more MRs",
                config.max_close,
                remaining,
            )
            stats.skipped_mrs += remaining
            break
        closed, deleted = _close_stale_merge_request(
            gitlab_client, repository, merge_request, config, stats
        )
        source_branch = _source_branch(merge_request)
        if not closed:
            stats.errors += 1
            continue
        stats.closed_mrs += 1
        if deleted is True:
            open_advisory_branches.discard(source_branch)
            handled_branches.add(source_branch)
            stats.deleted_branches += 1
        elif deleted is False:
            open_advisory_branches.discard(source_branch)
            stats.errors += 1
        # deleted is None: branch retained; keep it in open_advisory_branches.
    return handled_branches


def _close_stale_advisory_mrs(
    gitlab_client: Any,
    repository: str,
    project: Any,
    config: CleanupConfig,
    stats: CleanupStats,
) -> tuple[set[str], set[str]] | None:
    """Close stale advisory MRs. Return branch sets, or None if listing failed."""
    try:
        merge_requests = list(gitlab.iter_open_merge_requests(project))
    except Exception:
        logger.exception("failed to list open merge requests for %s", repository)
        stats.errors += 1
        return None
    open_advisory_branches, stale_mrs = _collect_stale_merge_requests(
        merge_requests, config, stats
    )
    handled_branches = _close_collected_merge_requests(
        gitlab_client,
        repository,
        stale_mrs,
        config,
        stats,
        open_advisory_branches,
    )
    return open_advisory_branches, handled_branches


def _should_delete_leftover_branch(
    branch: Any,
    project: Any,
    config: CleanupConfig,
    open_advisory_branches: set[str],
    handled_branches: set[str],
    default_branch: str,
    default_sha: str,
    stats: CleanupStats,
) -> bool:
    """Return True when leftover *branch* should be deleted. Updates skip stats."""
    name = _branch_name(branch)
    if not is_bot_advisory_branch(name, config.branch_prefix):
        if name.startswith(config.branch_prefix):
            logger.info("skipping branch %s: not a create-advisory name", name)
        return False
    if name in config.never_delete:
        stats.skipped_branches += 1
        return False
    if name in open_advisory_branches or name in handled_branches:
        stats.skipped_branches += 1
        return False
    if getattr(branch, "protected", False):
        logger.warning("skipping protected branch %s", name)
        stats.skipped_branches += 1
        return False
    tip_sha = _branch_commit_sha(branch)
    if not tip_sha:
        logger.warning("skipping branch %s: no commit SHA", name)
        stats.skipped_branches += 1
        return False
    if _is_claim_only_branch(project, tip_sha, default_sha, default_branch):
        logger.info(
            "skipping branch %s: tip is on %s (create-advisory claim)",
            name,
            default_branch,
        )
        stats.skipped_branches += 1
        return False
    committed_at = _branch_committed_at(branch)
    if not committed_at:
        logger.warning("skipping branch %s: no commit date", name)
        stats.skipped_branches += 1
        return False
    stale = _timestamp_is_stale(committed_at, config.stale_before)
    if stale is None:
        logger.warning("skipping branch %s: unparseable commit date %r", name, committed_at)
        stats.skipped_branches += 1
        return False
    if not stale:
        stats.skipped_branches += 1
        return False
    return True


def _delete_leftover_advisory_branches(
    gitlab_client: Any,
    repository: str,
    project: Any,
    config: CleanupConfig,
    stats: CleanupStats,
    open_advisory_branches: set[str],
    handled_branches: set[str],
) -> None:
    """Delete stale leftover advisory branches with no open MR."""
    try:
        branches = list(gitlab.iter_branches(project, search=config.branch_prefix))
    except Exception:
        logger.exception("failed to list branches for %s", repository)
        stats.errors += 1
        return

    default_branch = _default_branch_name(project)
    default_sha = _default_branch_sha(project, default_branch)
    if not default_sha:
        logger.warning("skipping leftover branch sweep: could not resolve default branch tip")
        return

    for branch in branches:
        if not _should_delete_leftover_branch(
            branch,
            project,
            config,
            open_advisory_branches,
            handled_branches,
            default_branch,
            default_sha,
            stats,
        ):
            continue
        name = _branch_name(branch)
        if not config.dry_run and _retain_branch_if_open_mr(
            gitlab_client, repository, name, stats
        ):
            continue
        if _delete_branch(
            gitlab_client,
            repository,
            name,
            dry_run=config.dry_run,
            never_delete=config.never_delete,
        ):
            stats.deleted_branches += 1
        else:
            stats.errors += 1


def cleanup_repository(
    gitlab_client: Any, repository: str, config: CleanupConfig
) -> CleanupStats:
    """Close stale advisory MRs and delete leftover branches in *repository*."""
    stats = CleanupStats()
    logger.info(
        "scanning %s (dry_run=%s, stale_before=%s)",
        gitlab.gitlab_project_path(repository),
        config.dry_run,
        config.stale_before.isoformat(),
    )
    project = _load_project(gitlab_client, repository, stats)
    if project is None:
        return stats

    branch_sets = _close_stale_advisory_mrs(gitlab_client, repository, project, config, stats)
    if branch_sets is None:
        return stats
    open_advisory_branches, handled_branches = branch_sets

    _delete_leftover_advisory_branches(
        gitlab_client,
        repository,
        project,
        config,
        stats,
        open_advisory_branches,
        handled_branches,
    )
    return stats


def run(secret_mounts: list[Path], config: CleanupConfig) -> CleanupStats:
    """Clean each GitLab repo described by *secret_mounts*."""
    totals = CleanupStats()
    for mount in secret_mounts:
        try:
            credentials = gitlab.read_credentials_from_mount(mount)
            gitlab_client = gitlab.client_from_credentials(credentials)
            stats = cleanup_repository(gitlab_client, credentials.git_repo, config)
        except Exception:
            logger.exception("failed cleanup for secret mount %s", mount)
            totals.errors += 1
            continue
        totals.add(stats)
    return totals


def main(argv: list[str] | None = None) -> int:
    """Parse CLI flags, run cleanup, and return 0 after a completed sweep.

    Isolated item errors are logged in the summary and must not fail the
    CronJob: Kubernetes would otherwise retry the Job (default backoffLimit
    6).
    """
    args = parse_args(argv)
    if not os.environ.get("CA_CERT_PATH"):
        os.environ["CA_CERT_PATH"] = DEFAULT_CA_CERT_PATH
    authentication.setup_ca_cert()
    stale_before = datetime.now(timezone.utc) - timedelta(hours=args.stale_after_hours)
    config = CleanupConfig(
        stale_before=stale_before,
        stale_hours=args.stale_after_hours,
        dry_run=args.dry_run,
        comment=args.comment,
        max_close=args.max_close,
        branch_prefix=args.branch_prefix,
        title_prefix=args.title_prefix,
    )
    stats = run(list(args.secret_mounts), config)
    logger.info(
        "cleanup complete: scanned_mrs=%s closed_mrs=%s deleted_branches=%s "
        "skipped_mrs=%s skipped_branches=%s errors=%s dry_run=%s",
        stats.scanned_mrs,
        stats.closed_mrs,
        stats.deleted_branches,
        stats.skipped_mrs,
        stats.skipped_branches,
        stats.errors,
        args.dry_run,
    )
    if stats.errors:
        logger.warning(
            "cleanup finished with %s item error(s); not failing the process",
            stats.errors,
        )
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
