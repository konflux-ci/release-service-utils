"""GitLab-specific helpers (OAuth2 git auth, raw file URLs, sparse clone, MRs)."""

from __future__ import annotations

import atexit
import math
import os
import stat
import tempfile
import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from gitlab import Gitlab
from gitlab.exceptions import GitlabConnectionError, GitlabError

from release_service_utils.helpers import authentication
from release_service_utils.helpers.logger import logger

from . import git

DEFAULT_BRANCH = "main"
_DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS = 60.0
# Cap merge-poll backoff so a finished pipeline is still noticed promptly.
_MAX_MERGE_POLL_INTERVAL_SECONDS = 60.0
# GitLab can accept auto-merge before the train entry is materialized.
_MERGE_TRAIN_ENTRY_GRACE_SECONDS = 60.0


_TRANSIENT_GITLAB_LOOKUP_CODES = frozenset({429, 500, 502, 503, 504})


def is_transient_gitlab_error(exc: BaseException) -> bool:
    """Return True when *exc* is a retryable GitLab API failure."""
    if isinstance(exc, GitlabConnectionError):
        return True
    if isinstance(exc, GitlabError):
        code = getattr(exc, "response_code", None)
        return code in _TRANSIENT_GITLAB_LOOKUP_CODES
    return False


def is_insufficient_scope_error(exc: BaseException) -> bool:
    """Return True when *exc* is a GitLab 403 from missing PAT API scopes."""
    if not isinstance(exc, GitlabError):
        return False
    if getattr(exc, "response_code", None) != 403:
        return False
    return "insufficient_scope" in str(exc).lower()


def is_not_found_error(exc: BaseException) -> bool:
    """Return True when *exc* is a GitLab 404."""
    if not isinstance(exc, GitlabError):
        return False
    return getattr(exc, "response_code", None) == 404


def _validate_positive_finite(name: str, value: float) -> None:
    """Reject non-finite or non-positive timing values before polling."""
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite number greater than zero")


def _merge_request_display_url(merge_request: Any) -> str:
    """Return a log- and error-friendly URL for *merge_request*."""
    return getattr(merge_request, "web_url", None) or str(getattr(merge_request, "iid", "?"))


def _poll_remaining_seconds(deadline: float) -> float:
    """Return seconds until *deadline*, or ``0.0`` when it has passed."""
    return max(0.0, deadline - time.monotonic())


def _gitlab_request_timeout_seconds(deadline: float) -> float:
    """Return a per-request timeout capped by the normal GitLab limit.

    Uses the smaller of the remaining poll budget and
    ``_DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS`` so one stalled call cannot
    consume nearly all retry time.
    """
    remaining = _poll_remaining_seconds(deadline)
    if remaining <= 0:
        return 0.0
    return min(remaining, _DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS)


def _sleep_for_poll_interval(deadline: float, poll_interval_seconds: float) -> None:
    """Sleep for *poll_interval_seconds*, capped so we do not pass *deadline*."""
    remaining = _poll_remaining_seconds(deadline)
    if remaining <= 0:
        return
    time.sleep(min(poll_interval_seconds, remaining))


def _next_merge_poll_interval(current_interval: float, *, base_interval: float) -> float:
    """Return the next backoff interval, doubling up to the merge-poll cap.

    The cap is at least *base_interval* so an explicitly large poll interval is
    not reduced on later iterations.
    """
    # RELEASE-2935: keep retries in the polling state machine so every attempt
    # refreshes MR state and shares the same deadline. A nested helpers.retry
    # loop would delay those checks and introduce a separate sleep budget.
    max_interval = max(base_interval, _MAX_MERGE_POLL_INTERVAL_SECONDS)
    return min(max_interval, current_interval * 2)


def _refresh_merge_request(
    merge_request: Any, *, deadline: float, expected_sha: str | None = None
) -> None:
    """Re-fetch *merge_request* from the API.

    ``ProjectMergeRequest`` does not include ``RefreshMixin`` in python-gitlab
    4+, so reload via the merge-request manager instead of ``.refresh()``.
    """
    request_timeout = _gitlab_request_timeout_seconds(deadline)
    if request_timeout <= 0:
        _raise_merge_request_timeout(merge_request)
    fresh = merge_request.manager.get(
        merge_request.get_id(),
        timeout=request_timeout,
        # The SDK can sleep for Retry-After longer than our merge deadline.
        # Let the caller log and retry transient errors within its own budget.
        max_retries=0,
    )
    # Use server fields only. ``attributes`` includes parent ids that belong
    # on ``_parent_attrs``, not in the MR ``_attrs`` map.
    fresh_attrs = getattr(fresh, "_attrs", None)
    if isinstance(fresh_attrs, dict):
        merge_request._update_attrs(dict(fresh_attrs))
    else:
        merge_request._update_attrs(dict(fresh.attributes))
    if expected_sha is not None:
        url = _merge_request_display_url(merge_request)
        actual_sha = getattr(merge_request, "sha", None)
        if actual_sha != expected_sha:
            raise RuntimeError(
                f"merge request {url} changed revision: expected {expected_sha}, "
                f"found {actual_sha or 'no SHA'}"
            )
        if getattr(merge_request, "target_branch", None) != DEFAULT_BRANCH:
            raise RuntimeError(f"merge request {url} changed target branch")
    if _poll_remaining_seconds(deadline) <= 0:
        _raise_merge_request_timeout(merge_request)


def _raise_merge_request_timeout(
    merge_request: Any, *, queue_error: GitlabError | None = None
) -> None:
    """Raise a timeout with MR state and the last enqueue error, when present."""
    if queue_error is not None:
        raise TimeoutError(
            f"timed out enqueueing merge request {_merge_request_display_url(merge_request)}; "
            f"last queue error: {queue_error}"
        ) from queue_error
    state = getattr(merge_request, "state", "") or ""
    url = _merge_request_display_url(merge_request)
    merge_status = getattr(merge_request, "merge_status", None)
    raise TimeoutError(
        f"timed out waiting for {url} to merge "
        f"(state={state!r}, merge_status={merge_status!r})"
    )


@dataclass(frozen=True)
class GitLabCredentials:
    """GitLab host, token, and Git author identity for repository operations."""

    gitlab_host: str
    access_token: str
    git_author_name: str
    git_author_email: str
    git_repo: str


@dataclass
class MergeTrainAttempt:
    """Track whether this task may cancel an advisory merge train entry."""

    queued_by_this_run: bool = False
    may_merge_without_this_run: bool = False


def read_credentials_from_mount(secret_mount: Path) -> GitLabCredentials:
    """Load credentials from *secret_mount*, where each field is a separate file.

    Expected files: ``gitlab_host``, ``gitlab_access_token``, ``git_author_name``,
    ``git_author_email``, ``git_repo``.
    """
    return GitLabCredentials(
        gitlab_host=authentication.read_mounted_text(secret_mount, "gitlab_host"),
        access_token=authentication.read_mounted_text(secret_mount, "gitlab_access_token"),
        git_author_name=authentication.read_mounted_text(secret_mount, "git_author_name"),
        git_author_email=authentication.read_mounted_text(secret_mount, "git_author_email"),
        git_repo=authentication.read_mounted_text(secret_mount, "git_repo"),
    )


def export_env_for_image_helpers(credentials: GitLabCredentials) -> None:
    """Set env vars some Git helpers in the task image expect."""
    os.environ["GITLAB_HOST"] = credentials.gitlab_host
    os.environ["ACCESS_TOKEN"] = credentials.access_token
    os.environ["GIT_AUTHOR_NAME"] = credentials.git_author_name
    os.environ["GIT_AUTHOR_EMAIL"] = credentials.git_author_email


def configure_git_oauth2_auth(access_token: str) -> None:
    """Set process env so git HTTPS uses OAuth2 without embedding the token in URLs.

    Installs a small `GIT_ASKPASS` helper for clone, fetch, and push in this
    process. Call once before any GitLab git operations.
    """
    fd, path = tempfile.mkstemp(prefix="git-askpass-", suffix=".sh")
    askpass = Path(path)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write('#!/bin/sh\nexec echo "$GITLAB_OAUTH2_TOKEN"\n')
    askpass.chmod(askpass.stat().st_mode | stat.S_IXUSR)
    atexit.register(lambda: askpass.unlink(missing_ok=True))
    os.environ["GIT_TERMINAL_PROMPT"] = "0"
    os.environ["GIT_ASKPASS"] = str(askpass)
    os.environ["GITLAB_OAUTH2_TOKEN"] = access_token


def gitlab_project_path(repository: str) -> str:
    """Normalize *repository* to a ``group/project`` path for the GitLab API."""
    repo = repository.strip()
    if "://" in repo:
        path = repo.split("://", 1)[1]
        if "/" in path:
            path = path.split("/", 1)[1]
        path = path.strip("/")
    else:
        path = repo.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    return path


def raw_file_url(
    git_repo: str,
    repo_relative_path: str,
    *,
    branch: str = DEFAULT_BRANCH,
) -> str:
    """Return the GitLab `/-/raw/<branch>/<path>` URL for a file in the repo."""
    return git_repo.replace(".git", "") + f"/-/raw/{branch}/{repo_relative_path}"


def clone_project_sparse(
    repository: str,
    revision: str | None,
    sparse_dirs: Sequence[str],
    *,
    parent_dir: Path,
    stderr_path: Path | None,
) -> Path:
    """Shallow sparse clone of a GitLab *repository* HTTPS URL.

    *revision* is the branch or tag to check out. ``None`` uses the remote
    default HEAD (no ``--branch``).

    Requires `configure_git_oauth2_auth()` in this process so git can
    authenticate without a token embedded in the clone URL.

    Returns the repository root directory.
    """
    return git.clone(
        parent_dir,
        repository,
        directory_name=git.repository_workdir_name(repository),
        revision=revision,
        sparse_dirs=sparse_dirs,
        shallow=True,
        stderr_path=stderr_path,
    )


def normalize_gitlab_url(gitlab_host: str) -> str:
    """Return a python-gitlab URL, adding ``https://`` when *gitlab_host* has no scheme.

    Production secrets store a hostname (e.g. ``gitlab.cee.redhat.com``). python-gitlab
    expects a full URL, so hostname-only values fail before an MR can be found or
    created. Already-complete URLs are returned unchanged.
    """
    host = gitlab_host.strip()
    if not host:
        raise ValueError("gitlab_host is required")
    if "://" in host:
        return host
    return f"https://{host}"


def client(
    host: str,
    private_token: str,
    *,
    timeout: float = _DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS,
) -> Gitlab:
    """Return a python-gitlab client for *host*."""
    return Gitlab(
        normalize_gitlab_url(host),
        private_token=private_token,
        timeout=timeout,
    )


def client_from_credentials(credentials: GitLabCredentials) -> Gitlab:
    """Build a python-gitlab client from mounted *credentials*."""
    return client(credentials.gitlab_host, credentials.access_token)


def get_project(gitlab_client: Gitlab, repository: str, **kwargs: Any) -> Any:
    """Return the python-gitlab project for *repository*."""
    return gitlab_client.projects.get(gitlab_project_path(repository), **kwargs)


def create_merge_request(
    gitlab_client: Gitlab,
    repository: str,
    *,
    source_branch: str,
    target_branch: str,
    title: str,
    description: str,
    remove_source_branch: bool = False,
) -> Any:
    """Create a merge request in *repository* and return the API object."""
    project = get_project(gitlab_client, repository)
    payload: dict[str, Any] = {
        "source_branch": source_branch,
        "target_branch": target_branch,
        "title": title,
        "description": description,
    }
    if remove_source_branch:
        payload["remove_source_branch"] = True
    merge_request = project.mergerequests.create(payload)
    if not getattr(merge_request, "web_url", None):
        raise ValueError("merge request created but web_url was empty")
    return merge_request


def iter_open_merge_requests(
    project: Any,
    *,
    search: str | None = None,
    per_page: int = 100,
) -> Iterator[Any]:
    """Yield open merge requests for an already-resolved *project*.

    Call ``get_project`` first when callers need distinct error handling for
    project lookup versus merge-request listing.
    """
    page = 1
    while True:
        list_kwargs: dict[str, Any] = {
            "state": "opened",
            "per_page": per_page,
            "page": page,
        }
        if search is not None:
            list_kwargs["search"] = search
        batch = project.mergerequests.list(**list_kwargs)
        if not batch:
            break
        yield from batch
        page += 1


def commit_is_ancestor_of(project: Any, commit_sha: str, ref: str) -> bool:
    """Return True when *commit_sha* is *ref* or an ancestor of *ref*.

    Uses GitLab's merge-base API so callers do not need a local clone. No
    common ancestor (unrelated histories, HTTP 404) returns False.
    """
    if not commit_sha or not ref:
        return False
    try:
        merge_base = project.repository_merge_base([ref, commit_sha])
    except GitlabError as exc:
        if is_not_found_error(exc):
            return False
        raise
    if isinstance(merge_base, dict):
        base_sha = merge_base.get("id")
    else:
        base_sha = getattr(merge_base, "id", None)
    if not base_sha:
        return False
    return str(base_sha).lower() == commit_sha.lower()


def iter_branches(
    project: Any,
    *,
    search: str | None = None,
    per_page: int = 100,
) -> Iterator[Any]:
    """Yield repository branches for an already-resolved *project*."""
    page = 1
    while True:
        list_kwargs: dict[str, Any] = {
            "per_page": per_page,
            "page": page,
        }
        if search is not None:
            list_kwargs["search"] = search
        batch = project.branches.list(**list_kwargs)
        if not batch:
            break
        yield from batch
        page += 1


def find_open_merge_request_by_source_branch(
    gitlab_client: Gitlab,
    repository: str,
    source_branch: str,
    *,
    request_timeout: float | None = None,
    deadline: float | None = None,
) -> Any | None:
    """Return the open merge request for *source_branch*, if any.

    When *deadline* is set, each API call recalculates a capped request timeout
    from the remaining poll budget. Otherwise *request_timeout* is used as a
    fixed per-call timeout when provided.
    """

    def _request_kwargs() -> dict[str, Any]:
        if deadline is not None:
            timeout = _gitlab_request_timeout_seconds(deadline)
            if timeout <= 0:
                raise TimeoutError(
                    "timed out waiting for open merge request on branch " f"{source_branch}"
                )
            return {"timeout": timeout}
        if request_timeout is not None:
            return {"timeout": request_timeout}
        return {}

    project = get_project(gitlab_client, repository, **_request_kwargs())
    found = project.mergerequests.list(
        state="opened",
        source_branch=source_branch,
        per_page=1,
        **_request_kwargs(),
    )
    if not found:
        return None
    return found[0]


def accept_merge_request(
    merge_request: Any,
    *,
    request_timeout: float,
    should_remove_source_branch: bool = True,
    expected_sha: str | None = None,
) -> Any:
    """Accept *merge_request* immediately and optionally drop the source branch.

    Call this only when GitLab reports the MR as mergeable (pipeline green when
    CI is required, or no pipeline when the project has none).
    """
    sha_param = {"sha": expected_sha} if expected_sha is not None else {}
    merge_request.merge(
        should_remove_source_branch=should_remove_source_branch,
        timeout=request_timeout,
        max_retries=0,
        **sha_param,
    )
    return merge_request


def is_merge_not_ready_error(exc: BaseException) -> bool:
    """Return True when GitLab rejected merge because the MR is not ready yet.

    Projects that require a green pipeline return HTTP 405 while CI is still
    running.
    """
    if not isinstance(exc, GitlabError):
        return False
    return getattr(exc, "response_code", None) == 405


def _head_pipeline_status(merge_request: Any) -> str | None:
    """Return the lowercase head pipeline status, or None when absent."""
    pipeline = getattr(merge_request, "head_pipeline", None)
    if pipeline is None:
        return None
    if isinstance(pipeline, dict):
        status = pipeline.get("status")
    else:
        status = getattr(pipeline, "status", None)
    if not status:
        return None
    return str(status).lower()


def _head_pipeline_id(merge_request: Any) -> str | None:
    """Return the MR head pipeline ID, if GitLab has reported one."""
    pipeline = getattr(merge_request, "head_pipeline", None)
    if isinstance(pipeline, dict):
        pipeline_id = pipeline.get("id")
    else:
        pipeline_id = getattr(pipeline, "id", None)
    return str(pipeline_id) if pipeline_id is not None else None


def merge_request_pipeline_failed(merge_request: Any) -> bool:
    """Return True when the MR head pipeline has failed or been canceled."""
    status = _head_pipeline_status(merge_request)
    return status in {"failed", "canceled", "cancelled"}


def merge_request_has_conflict(merge_request: Any) -> bool:
    """Return True when GitLab reports the MR cannot merge due to conflicts.

    Only an explicit detailed conflict is enough to delete the source branch.
    GitLab also reports ``cannot_be_merged`` while CI or mergeability checks
    are pending, so that legacy status alone must not trigger cleanup.
    """
    detailed = (getattr(merge_request, "detailed_merge_status", None) or "").lower()
    return detailed in {"conflict", "conflict_severity_blocked"}


def merge_request_is_mergeable(merge_request: Any) -> bool:
    """Return True when GitLab reports the MR can be merged now.

    ``mergeable`` / ``can_be_merged`` covers both no-CI projects and required CI
    that has already succeeded. While CI is still running, GitLab reports
    ``ci_still_running`` / ``ci_must_pass`` instead.
    """
    merge_status = (getattr(merge_request, "merge_status", None) or "").lower()
    detailed = (getattr(merge_request, "detailed_merge_status", None) or "").lower()
    if merge_status == "can_be_merged":
        return True
    return detailed == "mergeable"


def close_merge_request(merge_request: Any) -> None:
    """Close an open merge request."""
    merge_request.state_event = "close"
    merge_request.save()


def add_merge_request_note(merge_request: Any, body: str) -> None:
    """Add a comment on *merge_request*."""
    merge_request.notes.create({"body": body})


def delete_remote_branch(gitlab_client: Gitlab, repository: str, branch: str) -> None:
    """Delete *branch* from *repository*."""
    project = get_project(gitlab_client, repository)
    project.branches.delete(branch)


def cleanup_merge_request_branch(
    gitlab_client: Gitlab,
    repository: str,
    merge_request: Any,
    source_branch: str,
) -> None:
    """Close *merge_request* and delete *source_branch*, logging failures."""
    url = _merge_request_display_url(merge_request)
    try:
        close_merge_request(merge_request)
    except Exception:
        logger.exception("failed to close merge request %s", url)
    try:
        delete_remote_branch(gitlab_client, repository, source_branch)
    except Exception:
        logger.exception("failed to delete branch %s", source_branch)


def merge_request_is_merged(merge_request: Any) -> bool:
    """Return True when GitLab reports *merge_request* as merged.

    Fast-forward merges do not create a merge commit, so GitLab can return
    ``merge_commit_sha=null`` even after the MR lands on the target branch.
    Callers that need a particular file must still verify it on main.
    """
    return (getattr(merge_request, "state", "") or "") == "merged"


def add_merge_request_to_train(
    gitlab_client: Gitlab,
    repository: str,
    merge_request: Any,
    *,
    request_timeout: float,
    expected_sha: str | None = None,
) -> bool | None:
    """Queue an MR: True if added, False if queued, None if trains are disabled."""
    project = get_project(
        gitlab_client,
        repository,
        timeout=request_timeout,
        max_retries=0,
    )
    if getattr(project, "merge_trains_enabled", None) is False:
        logger.info("merge trains are disabled for %s; using a direct merge", repository)
        return None
    path = f"/projects/{project.id}/merge_trains/merge_requests/{merge_request.iid}"
    sha_param = {"sha": expected_sha} if expected_sha is not None else {}
    for auto_merge in (True, False):
        try:
            gitlab_client.http_post(
                path,
                post_data={"auto_merge": auto_merge, **sha_param},
                timeout=request_timeout,
                max_retries=0,
            )
        except GitlabError as exc:
            # A pinned request can also receive 409 when its SHA no longer matches.
            if exc.response_code == 409 and (
                expected_sha is None or "already set to auto-merge" in str(exc).lower()
            ):
                logger.info(
                    "merge request %s is already on the merge train", merge_request.web_url
                )
                return False
            if not auto_merge or exc.response_code != 400:
                raise
        else:
            break
    logger.info("queued merge request %s on the merge train", merge_request.web_url)
    return True


def get_merge_request_train_entry(
    gitlab_client: Gitlab,
    repository: str,
    merge_request: Any,
    *,
    request_timeout: float,
) -> dict[str, Any] | None:
    """Return the MR's train entry, or None while it has no entry."""
    project = get_project(
        gitlab_client,
        repository,
        timeout=request_timeout,
        max_retries=0,
    )
    path = f"/projects/{project.id}/merge_trains/merge_requests/{merge_request.iid}"
    try:
        response = gitlab_client.http_get(
            path,
            timeout=request_timeout,
            max_retries=0,
        )
    except GitlabError as exc:
        if getattr(exc, "response_code", None) == 404:
            return None
        raise
    if not isinstance(response, dict):
        raise RuntimeError(f"unexpected merge train response for {merge_request.web_url}")
    return response


def cancel_merge_request_auto_merge(
    gitlab_client: Gitlab,
    repository: str,
    merge_request: Any,
    *,
    request_timeout: float,
) -> bool:
    """Remove an MR from its merge train; return whether GitLab canceled it."""
    project = get_project(
        gitlab_client,
        repository,
        timeout=request_timeout,
        max_retries=0,
    )
    # GitLab 19.2 uses this endpoint to cancel both auto-merge and train entry.
    path = (
        f"/projects/{project.id}/merge_requests/{merge_request.iid}"
        "/cancel_merge_when_pipeline_succeeds"
    )
    response = gitlab_client.http_post(
        path,
        timeout=request_timeout,
        max_retries=0,
    )
    if isinstance(response, dict):
        if response.get("status") == "success":
            logger.info("canceled auto-merge for %s", merge_request.web_url)
            return True
        if response.get("status") == "error":
            logger.info("no auto-merge was pending for %s", merge_request.web_url)
            return False
    raise RuntimeError(
        f"unexpected auto-merge cancellation response for {merge_request.web_url}"
    )


def get_or_create_merge_request(
    gitlab_client: Gitlab,
    repository: str,
    *,
    source_branch: str,
    target_branch: str,
    title: str,
    description: str,
) -> Any:
    """Return an open MR for *source_branch*, creating one when missing."""
    existing = find_open_merge_request_by_source_branch(
        gitlab_client,
        repository,
        source_branch,
    )
    if existing is not None:
        return existing
    try:
        return create_merge_request(
            gitlab_client,
            repository,
            source_branch=source_branch,
            target_branch=target_branch,
            title=title,
            description=description,
            remove_source_branch=True,
        )
    except GitlabError:
        existing = find_open_merge_request_by_source_branch(
            gitlab_client,
            repository,
            source_branch,
        )
        if existing is not None:
            return existing
        raise


def _poll_merge_request_until_merged(
    merge_request: Any,
    *,
    timeout_seconds: float,
    poll_interval_seconds: float,
) -> Any:
    """Poll *merge_request* until it is merged.

    Checks immediately, then sleeps with bounded exponential backoff so long
    pipeline waits do not hammer the API at a fixed high rate.
    """
    _validate_positive_finite("timeout_seconds", timeout_seconds)
    _validate_positive_finite("poll_interval_seconds", poll_interval_seconds)
    deadline = time.monotonic() + timeout_seconds
    base_interval = float(max(1, math.ceil(poll_interval_seconds)))
    interval = base_interval

    while True:
        try:
            _refresh_merge_request(merge_request, deadline=deadline)
        except GitlabError as exc:
            if not is_transient_gitlab_error(exc):
                raise
            logger.warning(
                "transient GitLab error refreshing merge request %s: %s",
                _merge_request_display_url(merge_request),
                exc,
            )
        else:
            url = _merge_request_display_url(merge_request)
            if merge_request_is_merged(merge_request):
                logger.info("merge request %s is merged", url)
                return merge_request
            state = getattr(merge_request, "state", "") or ""
            if state in ("closed", "locked"):
                raise RuntimeError(f"merge request {url} is {state}")
            if merge_request_has_conflict(merge_request):
                raise RuntimeError(f"merge request {url} has a merge conflict")
            logger.info(
                "waiting for merge request %s (state=%s, merge_status=%s, "
                "detailed_merge_status=%s)",
                url,
                getattr(merge_request, "state", None),
                getattr(merge_request, "merge_status", None),
                getattr(merge_request, "detailed_merge_status", None),
            )

        if _poll_remaining_seconds(deadline) <= 0:
            _raise_merge_request_timeout(merge_request)
        _sleep_for_poll_interval(deadline, interval)
        interval = _next_merge_poll_interval(interval, base_interval=base_interval)


def wait_for_open_merge_request_by_source_branch(
    gitlab_client: Gitlab,
    repository: str,
    source_branch: str,
    *,
    timeout_seconds: float,
    poll_interval_seconds: float = 10,
) -> Any:
    """Poll until an open merge request exists for *source_branch*."""
    _validate_positive_finite("timeout_seconds", timeout_seconds)
    _validate_positive_finite("poll_interval_seconds", poll_interval_seconds)
    deadline = time.monotonic() + timeout_seconds
    interval = max(1, math.ceil(poll_interval_seconds))

    while True:
        if _gitlab_request_timeout_seconds(deadline) <= 0:
            raise TimeoutError(
                f"timed out waiting for open merge request on branch {source_branch}"
            )
        try:
            merge_request = find_open_merge_request_by_source_branch(
                gitlab_client,
                repository,
                source_branch,
                deadline=deadline,
            )
        except GitlabError as exc:
            if not is_transient_gitlab_error(exc):
                raise
            logger.warning(
                "transient GitLab error looking up merge request for branch %s: %s",
                source_branch,
                exc,
            )
            merge_request = None
        else:
            if _poll_remaining_seconds(deadline) <= 0:
                raise TimeoutError(
                    "timed out waiting for open merge request on branch " f"{source_branch}"
                )
            if merge_request is not None:
                return merge_request
            logger.info(
                "waiting for open merge request on branch %s",
                source_branch,
            )

        if _poll_remaining_seconds(deadline) <= 0:
            raise TimeoutError(
                f"timed out waiting for open merge request on branch {source_branch}"
            )
        _sleep_for_poll_interval(deadline, interval)


def push_merge_request_to_main(
    gitlab_client: Gitlab,
    repository: str,
    merge_request: Any,
    source_branch: str,
    *,
    timeout_seconds: float,
    use_merge_train: bool,
    poll_interval_seconds: float = 10,
    train_attempt: MergeTrainAttempt | None = None,
    cleanup_on_conflict: bool = True,
    retry_failed_pipeline: bool = False,
    expected_sha: str | None = None,
) -> Any:
    """Merge *merge_request* when ready and wait until it lands on main.

    Queue the MR on a merge train when *use_merge_train* is true and the project
    enables trains. A task reusing another run's MR can queue it if needed, but
    must disable conflict cleanup so it does not delete the other run's branch.
    Otherwise poll until GitLab reports the MR mergeable, then accept it directly.
    When supplied, require the expected revision and default target branch.

    Retry the specific strategy-not-ready enqueue error within the same budget.
    Re-enqueue at most twice if the train entry disappears. MR state, conflicts,
    and pipeline failures are checked again before every enqueue attempt.

    A task retry may restart one failed MR pipeline on a reused MR. Wait until
    GitLab reports that pipeline as the head before handling another failure.

    Polls immediately, then uses bounded exponential backoff between checks so
    long-running pipelines do not generate a fixed high rate of API calls.
    """
    _validate_positive_finite("timeout_seconds", timeout_seconds)
    _validate_positive_finite("poll_interval_seconds", poll_interval_seconds)
    deadline = time.monotonic() + timeout_seconds
    base_interval = float(max(1, math.ceil(poll_interval_seconds)))
    interval = base_interval
    # After a successful accept, only refresh until merged — do not call merge()
    # again (the MR may already be merged on the server).
    merge_accepted = False
    merge_queued = False
    train_seen = False
    train_queued_at: float | None = None
    last_train_pipeline: str | None = None
    restarted_pipeline_id: str | None = None
    previous_failed_pipeline_id: str | None = None
    train_requeues = 0
    last_queue_error: GitlabError | None = None
    if train_attempt is None:
        train_attempt = MergeTrainAttempt()

    while True:
        if _poll_remaining_seconds(deadline) <= 0:
            _raise_merge_request_timeout(merge_request, queue_error=last_queue_error)
        logger.info("checking merge request %s", _merge_request_display_url(merge_request))
        try:
            _refresh_merge_request(merge_request, deadline=deadline, expected_sha=expected_sha)
        except TimeoutError:
            _raise_merge_request_timeout(merge_request, queue_error=last_queue_error)
        except GitlabError as exc:
            if not is_transient_gitlab_error(exc):
                raise
            logger.warning(
                "transient GitLab error refreshing merge request %s: %s",
                _merge_request_display_url(merge_request),
                exc,
            )
        else:
            url = _merge_request_display_url(merge_request)
            if merge_request_is_merged(merge_request):
                logger.info("merge request %s is merged", url)
                return merge_request
            state = getattr(merge_request, "state", "") or ""
            if state in ("closed", "locked"):
                raise RuntimeError(f"merge request {url} is {state}")
            if getattr(merge_request, "draft", False) is True:
                raise RuntimeError(f"merge request {url} is a draft")
            if merge_request_has_conflict(merge_request):
                if cleanup_on_conflict:
                    cleanup_merge_request_branch(
                        gitlab_client,
                        repository,
                        merge_request,
                        source_branch,
                    )
                raise RuntimeError(f"merge request {url} has a merge conflict")
            if merge_request_pipeline_failed(merge_request):
                if retry_failed_pipeline and restarted_pipeline_id is None:
                    request_timeout = _gitlab_request_timeout_seconds(deadline)
                    if request_timeout <= 0:
                        _raise_merge_request_timeout(
                            merge_request, queue_error=last_queue_error
                        )
                    previous_failed_pipeline_id = _head_pipeline_id(merge_request)
                    if previous_failed_pipeline_id is None:
                        raise RuntimeError(
                            f"GitLab did not report the failed pipeline ID for {url}"
                        )
                    # Tekton retries reuse this MR. Start one new MR pipeline
                    # per task attempt instead of rereading the old failure.
                    pipeline = merge_request.pipelines.create(
                        {}, timeout=request_timeout, max_retries=0
                    )
                    pipeline_id = getattr(pipeline, "id", None)
                    if pipeline_id is None:
                        raise RuntimeError(
                            f"GitLab did not return an ID for the new pipeline of {url}"
                        )
                    restarted_pipeline_id = str(pipeline_id)
                    logger.info(
                        "started pipeline %s for reused merge request %s",
                        restarted_pipeline_id,
                        url,
                    )
                elif (
                    restarted_pipeline_id is None
                    or _head_pipeline_id(merge_request) != previous_failed_pipeline_id
                ):
                    raise RuntimeError(
                        f"merge request {url} pipeline "
                        f"{_head_pipeline_status(merge_request)!r} failed"
                    )
                # GitLab can still report the previous failed head pipeline
                # immediately after accepting a new one. Wait for it to appear.
                if _poll_remaining_seconds(deadline) <= 0:
                    _raise_merge_request_timeout(merge_request, queue_error=last_queue_error)
                _sleep_for_poll_interval(deadline, interval)
                interval = _next_merge_poll_interval(interval, base_interval=base_interval)
                continue

            request_timeout = _gitlab_request_timeout_seconds(deadline)
            if request_timeout <= 0:
                _raise_merge_request_timeout(merge_request, queue_error=last_queue_error)

            if use_merge_train and not merge_queued:
                logger.info("adding merge request %s to the merge train", url)
                try:
                    queued_by_this_run = add_merge_request_to_train(
                        gitlab_client,
                        repository,
                        merge_request,
                        request_timeout=request_timeout,
                        expected_sha=expected_sha,
                    )
                except GitlabError as exc:
                    strategy_not_ready = (
                        getattr(exc, "response_code", None) == 400
                        and "no available merge train strategy" in str(exc).lower()
                    )
                    if not (strategy_not_ready or is_transient_gitlab_error(exc)):
                        raise
                    last_queue_error = exc
                    # The POST may have succeeded despite a lost response. A
                    # later 409 cannot establish ownership in that case.
                    if not strategy_not_ready:
                        train_attempt.may_merge_without_this_run = True
                    logger.warning(
                        "transient GitLab error queuing merge request %s: %s", url, exc
                    )
                else:
                    # A resolved enqueue attempt also includes switching to
                    # direct merging when trains have been disabled.
                    last_queue_error = None
                    if queued_by_this_run is None:
                        use_merge_train = False
                    else:
                        merge_queued = True
                        train_attempt.queued_by_this_run = queued_by_this_run
                        train_attempt.may_merge_without_this_run = not queued_by_this_run
                        train_queued_at = time.monotonic()

            if use_merge_train and merge_queued:
                train_request_timeout = _gitlab_request_timeout_seconds(deadline)
                if train_request_timeout <= 0:
                    _raise_merge_request_timeout(merge_request, queue_error=last_queue_error)
                try:
                    train_entry = get_merge_request_train_entry(
                        gitlab_client,
                        repository,
                        merge_request,
                        request_timeout=train_request_timeout,
                    )
                except GitlabError as exc:
                    if not is_transient_gitlab_error(exc):
                        raise
                    logger.warning(
                        "transient GitLab error checking train for %s: %s", url, exc
                    )
                else:
                    if train_entry is None:
                        # A 202 response schedules entry after MR checks pass.
                        # Once an entry was observed, 404 means GitLab dropped it.
                        waiting_to_enter = bool(
                            getattr(merge_request, "merge_when_pipeline_succeeds", False)
                        )
                        within_grace = (
                            train_queued_at is not None
                            and time.monotonic() - train_queued_at
                            < _MERGE_TRAIN_ENTRY_GRACE_SECONDS
                        )
                        ready_but_missing = _head_pipeline_status(merge_request) == "success"
                        if train_seen or (
                            not within_grace and (not waiting_to_enter or ready_but_missing)
                        ):
                            # Ownership belongs to the missing entry, never a
                            # replacement that another run may have established.
                            train_attempt.queued_by_this_run = False
                            train_attempt.may_merge_without_this_run = True
                            # Re-enqueue through GitLab's normal checks regardless
                            # of the removal reason, within the original deadline.
                            if train_requeues < 2:
                                train_requeues += 1
                                merge_queued = False
                                train_seen = False
                                logger.warning(
                                    "requeueing merge request %s after its train entry "
                                    "disappeared (attempt %s/2)",
                                    url,
                                    train_requeues,
                                )
                                if _poll_remaining_seconds(deadline) <= 0:
                                    _raise_merge_request_timeout(
                                        merge_request, queue_error=last_queue_error
                                    )
                                _sleep_for_poll_interval(deadline, interval)
                                interval = _next_merge_poll_interval(
                                    interval, base_interval=base_interval
                                )
                                continue
                            detail = (
                                f"; last train pipeline: {last_train_pipeline}"
                                if last_train_pipeline
                                else ""
                            )
                            raise RuntimeError(
                                f"merge request {url} is no longer on the merge train{detail}"
                            )
                        logger.info(
                            "waiting for merge request %s to enter the merge train", url
                        )
                    else:
                        train_seen = True
                        pipeline = train_entry.get("pipeline")
                        if isinstance(pipeline, dict):
                            last_train_pipeline = (
                                pipeline.get("web_url") or last_train_pipeline
                            )
                        logger.info(
                            "merge request %s train status=%s pipeline=%s",
                            url,
                            train_entry.get("status"),
                            last_train_pipeline,
                        )

            if (
                not use_merge_train
                and merge_request_is_mergeable(merge_request)
                and not merge_accepted
            ):
                logger.info("accepting merge request %s", url)
                try:
                    accept_merge_request(
                        merge_request,
                        request_timeout=request_timeout,
                        expected_sha=expected_sha,
                    )
                except GitlabError as exc:
                    if is_merge_not_ready_error(exc):
                        logger.info(
                            "merge request %s not ready to accept yet: %s",
                            url,
                            exc,
                        )
                    elif is_transient_gitlab_error(exc):
                        logger.warning(
                            "transient GitLab error accepting merge request %s: %s",
                            url,
                            exc,
                        )
                    else:
                        raise
                else:
                    merge_accepted = True
                    try:
                        _refresh_merge_request(
                            merge_request, deadline=deadline, expected_sha=expected_sha
                        )
                    except GitlabError as exc:
                        if not is_transient_gitlab_error(exc):
                            raise
                        logger.warning(
                            "transient GitLab error refreshing merge request %s: %s",
                            url,
                            exc,
                        )
                    else:
                        if merge_request_is_merged(merge_request):
                            logger.info("merge request %s is merged", url)
                            return merge_request

            logger.info(
                "waiting for merge request %s (state=%s, merge_status=%s, "
                "detailed_merge_status=%s, head_pipeline=%s)",
                url,
                getattr(merge_request, "state", None),
                getattr(merge_request, "merge_status", None),
                getattr(merge_request, "detailed_merge_status", None),
                _head_pipeline_status(merge_request),
            )

        if _poll_remaining_seconds(deadline) <= 0:
            _raise_merge_request_timeout(merge_request, queue_error=last_queue_error)
        _sleep_for_poll_interval(deadline, interval)
        interval = _next_merge_poll_interval(interval, base_interval=base_interval)


def wait_until_merged(
    merge_request: Any,
    *,
    timeout_seconds: float,
    poll_interval_seconds: float = 10,
) -> Any:
    """Poll *merge_request* until it is merged.

    Checks immediately, then sleeps with bounded exponential backoff starting
    at *poll_interval_seconds*. Raises ``ValueError`` when *timeout_seconds* or
    *poll_interval_seconds* are not finite and positive. Raises ``RuntimeError``
    if the MR is closed or locked. Raises ``TimeoutError`` if it is still
    unmerged when the deadline is reached.
    """
    return _poll_merge_request_until_merged(
        merge_request,
        timeout_seconds=timeout_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )
