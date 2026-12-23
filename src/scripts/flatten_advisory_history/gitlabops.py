"""GitLab helpers used only by flatten_advisory_history.

Paper-trail lookup and clone-URL host parsing live here. Project path
normalization uses ``vcs.gitlab.gitlab_project_path``.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import quote

import requests

from release_service_utils.helpers import http_client
from release_service_utils.helpers.vcs import gitlab

SEE_MERGE_REQUEST_PREFIX = "See merge request "
ORIGINAL_COMMIT_PREFIX = "Original-Commit: "
_MR_LOOKUP_WORKERS = 4


def _clone_url_host_and_path(url: str) -> tuple[str | None, str]:
    """Return ``(host, group/project)`` from a clone URL.

    Strip userinfo before anything else so a token never lands in a commit
    message. Accept HTTPS, SSH, and credentialed URLs.
    """
    raw = url.strip()
    if not raw:
        raise ValueError("clone URL is empty")
    host: str | None = None
    if "://" in raw:
        _, remainder = raw.split("://", 1)
        remainder = remainder.lstrip("/")
        authority = remainder.split("/", 1)[0]
        if "@" in authority:
            remainder = remainder.split("@", 1)[1]
        if "/" in remainder:
            hostpart, path = remainder.split("/", 1)
        else:
            hostpart, path = remainder, ""
        host = hostpart.split(":", 1)[0] or None
    elif "@" in raw and ":" in raw.split("@", 1)[1]:
        after_at = raw.split("@", 1)[1]
        host, path = after_at.split(":", 1)
    else:
        path = raw.lstrip("/")
    path = path.strip("/")
    if path.endswith(".git"):
        path = path[: -len(".git")]
    path = path.strip("/")
    return host, path


def project_path_from_clone_url(url: str) -> str:
    """Return ``group/project`` from a clone URL."""
    raw = url.strip()
    if not raw:
        raise ValueError("clone URL is empty")
    path = gitlab.gitlab_project_path(clone_url_without_userinfo(raw))
    if not path or "/" not in path:
        raise ValueError(f"could not parse project path from clone URL {url!r}")
    return path


def host_from_clone_url(url: str) -> str:
    """Return the GitLab hostname from a clone URL."""
    host, _path = _clone_url_host_and_path(url)
    if not host:
        raise ValueError(f"could not parse host from clone URL {url!r}")
    return host


def clone_url_without_userinfo(url: str) -> str:
    """Return *url* with ``user:token@`` removed from HTTPS/SSH URLs."""
    raw = url.strip()
    if "://" not in raw:
        return raw
    scheme, remainder = raw.split("://", 1)
    remainder = remainder.lstrip("/")
    authority = remainder.split("/", 1)[0]
    if "@" in authority:
        remainder = remainder.split("@", 1)[1]
    return f"{scheme}://{remainder}"


def _commit_merge_requests_url(host: str, project_id: int | str, sha: str) -> str:
    """Return the GitLab REST URL for MRs that produced *sha*."""
    base = gitlab.normalize_gitlab_url(host).rstrip("/")
    encoded_sha = quote(sha, safe="")
    return (
        f"{base}/api/v4/projects/{project_id}/repository/commits/"
        f"{encoded_sha}/merge_requests"
    )


def list_commit_merge_requests(
    *,
    host: str,
    token: str,
    project_id: int | str,
    sha: str,
) -> list[dict[str, Any]]:
    """Return MRs GitLab associates with *sha*.

    GET ``/projects/:id/repository/commits/:sha/merge_requests``. Empty list
    or HTTP 404 means GitLab has no MR for that SHA. Retries HTTP 429 via
    ``http_client.get_text``.
    """
    url = _commit_merge_requests_url(host, project_id, sha)
    headers = {"PRIVATE-TOKEN": token}
    try:
        text = http_client.get_text(url, headers=headers)
    except requests.HTTPError as exc:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)
        if status == 404:
            return []
        raise
    data = json.loads(text)
    if data is None:
        return []
    if not isinstance(data, list):
        raise TypeError(f"unexpected merge-request payload for {sha}: {type(data)}")
    return data


def lookup_merge_requests_for_shas(
    *,
    host: str,
    token: str,
    project_id: int | str,
    shas: Sequence[str],
    max_workers: int = _MR_LOOKUP_WORKERS,
) -> dict[str, list[dict[str, Any]]]:
    """Look up per-SHA merge requests with modest concurrency."""
    unique = [sha for sha in dict.fromkeys(shas) if sha]
    if not unique:
        return {}
    workers = max(1, min(max_workers, len(unique)))

    def _one(sha: str) -> tuple[str, list[dict[str, Any]]]:
        return sha, list_commit_merge_requests(
            host=host,
            token=token,
            project_id=project_id,
            sha=sha,
        )

    results: dict[str, list[dict[str, Any]]] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for sha, mrs in pool.map(_one, unique):
            results[sha] = mrs
    return results


def pick_main_merge_request(
    merge_requests: Sequence[dict[str, Any]],
    *,
    target_branch: str = gitlab.DEFAULT_BRANCH,
) -> dict[str, Any] | None:
    """Return an MR targeting *target_branch*, else the first entry."""
    if not merge_requests:
        return None
    for merge_request in merge_requests:
        if merge_request.get("target_branch") == target_branch:
            return merge_request
    return merge_requests[0]


def iid_from_merge_requests(
    merge_requests: Sequence[dict[str, Any]],
    *,
    target_branch: str = gitlab.DEFAULT_BRANCH,
) -> int | None:
    """Return the iid of the preferred MR, or None when the list is empty."""
    chosen = pick_main_merge_request(merge_requests, target_branch=target_branch)
    if chosen is None:
        return None
    iid = chosen.get("iid")
    if iid is None:
        return None
    return int(iid)


def message_has_see_merge_request(message: str) -> bool:
    """Return True when *message* already has a See merge request trailer."""
    for line in message.splitlines():
        if line.startswith(SEE_MERGE_REQUEST_PREFIX):
            return True
    return False


def message_has_original_commit(message: str) -> bool:
    """Return True when *message* already has an Original-Commit trailer."""
    for line in message.splitlines():
        if line.startswith(ORIGINAL_COMMIT_PREFIX):
            return True
    return False


def build_paper_trail_message(
    subject: str,
    body: str,
    *,
    old_sha: str,
    project_path: str | None,
    iid: int | None,
) -> str:
    """Return a rewritten commit message with paper-trail trailers.

    Keep an existing ``See merge request`` trailer (do not duplicate). Always
    add ``Original-Commit`` when the SHA changes. A missing MR adds
    Original-Commit only.
    """
    body = body.strip("\n")
    parts = [subject.strip()]
    if body:
        parts.append("")
        parts.append(body)
    message = "\n".join(parts).rstrip() + "\n"
    if iid is not None and project_path and not message_has_see_merge_request(message):
        message = message.rstrip() + f"\n{SEE_MERGE_REQUEST_PREFIX}{project_path}!{iid}\n"
    if not message_has_original_commit(message):
        message = message.rstrip() + f"\n{ORIGINAL_COMMIT_PREFIX}{old_sha}\n"
    return message
