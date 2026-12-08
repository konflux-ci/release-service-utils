"""Recover a confirmed advisory ID collision on an existing merge request."""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import requests
import yaml
from gitlab import Gitlab
from gitlab.exceptions import GitlabError

from release_service_utils.helpers import advisory_data
from release_service_utils.helpers.logger.logger import logger
from release_service_utils.helpers.vcs import git, gitlab

# Longer than the task's shared merge deadline, so a dead worker cannot keep
# the revision locked indefinitely and a live worker cannot outlast its claim.
_CLAIM_TTL_SECONDS = 3600
_COLLISION_JOB = "validate-advisory-live-ids"
_COLLISION_ARTIFACT = "advisory-id-conflicts.json"


class AdvisoryMergeRejected(RuntimeError):
    """Keep the verified MR revision and failure available for recovery."""

    def __init__(
        self,
        message: str,
        merge_request: Any,
        reason: gitlab.MergeRequestConflict | gitlab.MergeTrainDropped,
    ) -> None:
        """Record the refreshed MR and the specific GitLab failure."""
        super().__init__(message)
        self.merge_request = merge_request
        self.reason = reason


@dataclass(frozen=True)
class _AdvisoryFile:
    """Identify a repository-relative advisory file in either repository layout."""

    path: Path

    @property
    def number_path(self) -> Path:
        return self.path.parent if self.path.name == "advisory.yaml" else self.path

    @property
    def year(self) -> str:
        return self.number_path.parent.name

    @property
    def advisory_id(self) -> str:
        return f"{self.year}:{int(self.number_path.stem):04d}"

    def renumber(self, number: str) -> Path:
        """Return the replacement path in the same year, tenant, and layout."""
        year_dir = self.number_path.parent
        if self.path.name == "advisory.yaml":
            return year_dir / number / self.path.name
        return year_dir / f"{number}.yaml"


def _match_id(document: Any, advisory_id: str) -> bool:
    if not isinstance(document, dict):
        return False
    year, number = advisory_data.get_advisory_metadata_name(document).partition(":")[::2]
    return number.isascii() and number.isdigit() and f"{year}:{int(number):04d}" == advisory_id


def _added_advisory(merge_request: Any, timeout: float) -> _AdvisoryFile | None:
    diff = merge_request.changes(timeout=timeout, max_retries=0)
    changes = diff.get("changes", [])
    if (
        diff.get("overflow")
        or (diff.get("diff_refs") or {}).get("head_sha") != merge_request.sha
        or len(changes) != 1
    ):
        return None
    change = changes[0]
    path = change.get("new_path") or ""
    if change.get("new_file") and advisory_data.is_advisory_path(path):
        return _AdvisoryFile(Path(path))
    return None


def _train_collision_paths(
    gitlab_client: Gitlab,
    repository: str,
    mr: Any,
    pipeline_id: str | None,
    advisory: _AdvisoryFile,
    timeout: Callable[[], float],
) -> list[str]:
    """Read proof from the current revision's latest failed train pipeline."""
    ref = f"refs/merge-requests/{mr.iid}/train"
    pipelines = mr.pipelines.list(page=1, per_page=20, timeout=timeout(), max_retries=0)
    train_pipeline = max(
        (pipeline for pipeline in pipelines if pipeline.ref == ref),
        key=lambda pipeline: pipeline.id,
        default=None,
    )
    if (
        train_pipeline is None
        or train_pipeline.status != "failed"
        or (pipeline_id is not None and str(train_pipeline.id) != pipeline_id)
    ):
        return []

    project = gitlab.get_project(gitlab_client, repository, timeout=timeout(), max_retries=0)
    pipeline = project.pipelines.get(train_pipeline.id, lazy=True)
    for job in pipeline.jobs.list(
        scope=["failed"], iterator=True, timeout=timeout(), max_retries=0
    ):
        if job.name != _COLLISION_JOB:
            continue
        try:
            report = json.loads(
                project.jobs.get(job.id, lazy=True).artifact(
                    _COLLISION_ARTIFACT, timeout=timeout(), max_retries=0
                )
            )
        except GitlabError as exc:
            if exc.response_code != 404:
                raise
            return []
        except (ValueError, UnicodeError, TypeError):
            return []
        if (
            not isinstance(report, dict)
            or report.get("version") != 1
            or report.get("pipeline_id") != train_pipeline.id
            or report.get("merge_request_iid") != mr.iid
            or report.get("source_sha") != mr.sha
            or not isinstance(report.get("collisions"), list)
        ):
            return []
        for collision in report["collisions"]:
            if (
                not isinstance(collision, dict)
                or collision.get("advisory_id") != advisory.advisory_id
                or collision.get("path") != advisory.path.as_posix()
            ):
                continue
            paths = collision.get("conflicting_paths")
            if isinstance(paths, list) and all(
                isinstance(path, str)
                and advisory_data.is_advisory_path(path)
                and Path(path) != advisory.path
                and _AdvisoryFile(Path(path)).advisory_id == advisory.advisory_id
                for path in paths
            ):
                return paths
    return []


@contextmanager
def _claim_recovery(repo_root: Path, mr: Any, *, stderr_path: Path) -> Iterator[bool]:
    """Lease one recovery attempt per MR revision before reserving an ID."""
    claim_branch = f"konflux-advisory-recovery-{mr.iid}-{mr.sha}"
    previous_claim = git.remote_branch_sha(repo_root, claim_branch, stderr_path=stderr_path)
    if previous_claim and (
        time.time() - git.commit_timestamp(repo_root, previous_claim, stderr_path=stderr_path)
        < _CLAIM_TTL_SECONDS
    ):
        yield False
        return

    claim_sha = git.create_empty_commit(
        repo_root, "HEAD", f"Claim advisory ID recovery {uuid4()}", stderr_path=stderr_path
    )
    try:
        git.push_branch_with_lease(
            repo_root,
            claim_branch,
            expected_sha=previous_claim or "",
            revision=claim_sha,
            stderr_path=stderr_path,
        )
    except subprocess.CalledProcessError:
        current_claim = git.remote_branch_sha(repo_root, claim_branch, stderr_path=stderr_path)
        if current_claim == previous_claim or current_claim is None:
            raise
        if current_claim != claim_sha:
            yield False
            return
        # A lost push response can still have created our claim.

    try:
        yield True
    finally:
        try:
            git.delete_branch_with_lease(
                repo_root, claim_branch, expected_sha=claim_sha, stderr_path=stderr_path
            )
        except subprocess.CalledProcessError:
            logger.warning("could not release advisory recovery claim %s", claim_branch)


def _refresh(mr: Any, timeout: float) -> Any:
    return mr.manager.get(mr.get_id(), timeout=timeout, max_retries=0)


def recover(
    *,
    rejection: AdvisoryMergeRejected,
    gitlab_client: Gitlab,
    repository: str,
    repo_root: Path,
    advisory_base: Path,
    source_branch: str,
    custom_live_id: bool,
    reserve_live_id: Callable[[], int],
    check_unused: Callable[[str, str], None],
    validate_yaml: Callable[[Path], None],
    remaining_time: Callable[[], float],
    stderr_path: Path,
) -> tuple[Any, str | None] | None:
    """Renumber an advisory with a confirmed collision and an inactive MR."""
    mr = rejection.merge_request
    expected_sha = mr.sha

    def timeout() -> float:
        return min(30, remaining_time())

    def is_idle(current: Any) -> bool:
        return (
            current.state == "opened"
            and current.sha == expected_sha
            and current.merge_when_pipeline_succeeds is False
            and gitlab.get_merge_request_train_entry(
                gitlab_client, repository, current, request_timeout=timeout()
            )
            is None
        )

    def source_is_unchanged() -> bool:
        git.fetch(repo_root, "origin", source_branch, stderr_path=stderr_path)
        return git.rev_parse(repo_root, "FETCH_HEAD", stderr_path=stderr_path) == expected_sha

    if (
        not expected_sha
        or mr.source_branch != source_branch
        or mr.target_branch != gitlab.DEFAULT_BRANCH
        or mr.source_project_id != mr.target_project_id
        or not is_idle(mr)
    ):
        return None
    current_user = gitlab_client.http_get("/user", timeout=timeout(), max_retries=0)
    if mr.author["id"] != current_user["id"]:
        return None

    advisory = _added_advisory(mr, timeout())
    if advisory is None or not (repo_root / advisory.path).is_relative_to(advisory_base):
        return None

    git.sync_to_origin_main(repo_root, stderr_path=stderr_path)
    if not source_is_unchanged():
        return None
    old_path = advisory.path.as_posix()
    candidate = yaml.safe_load(
        git.show_file(repo_root, expected_sha, old_path, stderr_path=stderr_path)
    )
    if not _match_id(candidate, advisory.advisory_id):
        return None

    if isinstance(rejection.reason, gitlab.MergeTrainDropped):
        try:
            conflicts = _train_collision_paths(
                gitlab_client, repository, mr, rejection.reason.pipeline_id, advisory, timeout
            )
        except (GitlabError, requests.RequestException) as exc:
            logger.warning(
                "could not verify duplicate-ID artifact for %s: %s", mr.web_url, exc
            )
            return None
    else:
        published_path = repo_root / advisory.path
        if not gitlab.merge_request_has_conflict(mr) or not published_path.is_file():
            return None
        published = advisory_data.load_advisory_yaml(published_path)
        if (
            not _match_id(published, advisory.advisory_id)
            or candidate["spec"]["content"] == published["spec"]["content"]
        ):
            return None
        conflicts = [old_path]

    if not conflicts:
        return None
    if custom_live_id:
        raise ValueError(
            f"requested advisory ID {advisory.advisory_id} is already in use at "
            f"{', '.join(conflicts)}; choose an unused ID or omit live_id"
        )

    with _claim_recovery(repo_root, mr, stderr_path=stderr_path) as claimed:
        current = _refresh(mr, timeout())
        if gitlab.merge_request_is_merged(current):
            return current, None
        if not claimed or not is_idle(current) or not source_is_unchanged():
            return None

        number = f"{reserve_live_id():04d}"
        # Refresh the target tip before building the replacement commit.
        git.sync_to_origin_main(repo_root, stderr_path=stderr_path)
        check_unused(advisory.year, number)
        new_id = f"{advisory.year}:{number}"
        new_path = advisory.renumber(number)
        replacement = repo_root / new_path
        replacement.parent.mkdir(parents=True, exist_ok=True)
        candidate["metadata"]["name"] = new_id
        replacement.write_text(
            advisory_data.json_dict_to_yaml_text(candidate), encoding="utf-8"
        )
        validate_yaml(replacement)
        new_repo_path = new_path.as_posix()
        git.index_add_commit(
            repo_root,
            [new_repo_path],
            f"[Konflux Release] replace duplicate advisory {advisory.advisory_id}",
            stderr_path=stderr_path,
        )
        new_sha = git.rev_parse(repo_root, "HEAD", stderr_path=stderr_path)

        current = _refresh(mr, timeout())
        if gitlab.merge_request_is_merged(current):
            return current, None
        if not is_idle(current):
            return None
        # Preserve the winning advisory and reject any concurrent source update.
        git.push_branch_with_lease(
            repo_root, source_branch, expected_sha=expected_sha, stderr_path=stderr_path
        )

    logger.info(
        "replaced duplicate advisory %s with %s in %s",
        advisory.advisory_id,
        new_id,
        mr.web_url,
    )
    while True:
        current = _refresh(mr, timeout())
        if current.sha == new_sha and (current.diff_refs or {}).get("head_sha") == new_sha:
            return current, new_repo_path
        if current.state != "opened" or current.sha not in (expected_sha, new_sha):
            raise RuntimeError(f"merge request {current.web_url} changed during recovery")
        time.sleep(min(2, remaining_time()))
