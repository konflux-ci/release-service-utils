#!/usr/bin/env python3
"""Push snapshot images to destination registries using cosign copy and oras cp.

For each component in the snapshot, copies container images (and optionally
source containers and migration artifacts) to all configured destination
repositories with the specified tags.  Jobs are submitted to a thread pool
and run concurrently, except that jobs copying the same underlying image
content (tracked by content digest) are serialized against each other via a
per-digest lock, since running them concurrently would race to upload the
same layers to a destination that does not have them yet.  Produces a JSON
results file with image metadata.
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import threading
import time
import re

from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from dataclasses import dataclass, field
from typing import Any, Callable

from release_service_utils.helpers import (
    authentication,
    file,
    image_ref,
    memory_throttle,
    oci_auth,
    oras_utils,
    retry_safety,
    retry,
    skopeo,
    subprocess_cmd,
)
from release_service_utils.helpers import snapshot as snapshot_helper
from release_service_utils.helpers.logger import logger

MEMORY_THRESHOLD = 80
BURST_SIZE = 5
STABILIZATION_DELAY = 2.0

MULTI_ARCH_MEDIA_TYPES = frozenset(
    {
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.index.v1+json",
    }
)


@dataclass(frozen=True)
class PushJob:
    """Parameters for a single image push operation."""

    origin_digest: str
    name: str
    # Backward compatibility: None for old components with no version. Drop
    # the | None once every component has a version.
    version: str | None
    container_image: str
    repository_url: str
    tag: str
    platform: str
    source_auth_file: Path
    retries: int
    copy_bundle_migrations: bool
    # Per-architecture manifest digests of a multi-arch image. Attached scan
    # reports (e.g. roxctl) hang off the per-arch manifests, not the top-level
    # index, so artifact discovery must walk these as well as the image ref.
    arch_digests: tuple[str, ...] = ()
    retry_safety_recorder: retry_safety.RetrySafetyRecorder = field(
        default_factory=retry_safety.RetrySafetyRecorder.disabled
    )


@dataclass(frozen=True)
class MigrationJob:
    """Parameters for a migration artifact push operation."""

    source_repo: str
    migration_digest: str
    name: str
    # Backward compatibility: None for old components with no version. Drop
    # the | None once every component has a version.
    version: str | None
    repository_url: str
    migration_tag: str
    source_auth_file: Path
    retries: int
    retry_safety_recorder: retry_safety.RetrySafetyRecorder = field(
        default_factory=retry_safety.RetrySafetyRecorder.disabled
    )


def create_source_auth_file(container_image: str) -> Path:
    """Create an auth file for the source registry with a repo-level key.

    oras has very limited support for selecting the right auth entry from
    a multi-entry credentials file, so we create a custom auth file with
    just one entry keyed by the full repository path (instead of the bare
    registry hostname) so that ``oras resolve`` and ``cosign copy`` can
    match credentials correctly.
    """
    reg = image_ref.registry(container_image)
    source_repo = image_ref.repository(container_image)
    auth_json_str = oci_auth.auth_json(container_image, check=False)
    auth_data = json.loads(auth_json_str)

    auths = auth_data.get("auths", {})
    if reg in auths:
        auths[source_repo] = auths.pop(reg)
    auth_data["auths"] = auths

    auth_file = file.make_tempfile_path("source-auth-")
    auth_file.write_text(json.dumps(auth_data), encoding="utf-8")
    return auth_file


def create_dest_auth_file(repository_url: str) -> Path:
    """Create an auth file for the destination registry.

    For docker.io the auth entry is kept as-is (uses
    ``https://index.docker.io/v1/``).  For other registries the key is
    remapped to the full repository path so that source and destination
    entries can coexist in the combined auth file used by ``cosign copy``.
    """
    reg = image_ref.registry(repository_url)
    auth_json_str = oci_auth.auth_json(repository_url, check=False)
    auth_data = json.loads(auth_json_str)

    if reg != "docker.io":
        auths = auth_data.get("auths", {})
        if reg in auths:
            auths[repository_url] = auths.pop(reg)
        auth_data["auths"] = auths

    auth_file = file.make_tempfile_path("dest-auth-")
    auth_file.write_text(json.dumps(auth_data), encoding="utf-8")
    return auth_file


def create_combined_docker_config(source_auth_file: Path, dest_auth_file: Path) -> Path:
    """Merge source and dest auth files into a Docker config directory.

    Returns the path to a temporary directory containing ``config.json``.
    """
    source_data = json.loads(source_auth_file.read_text(encoding="utf-8"))
    dest_data = json.loads(dest_auth_file.read_text(encoding="utf-8"))

    combined: dict[str, Any] = {}
    for d in [source_data, dest_data]:
        for key, value in d.items():
            if isinstance(value, dict) and isinstance(combined.get(key), dict):
                combined[key].update(value)
            else:
                combined[key] = value

    config_dir = Path(tempfile.mkdtemp(prefix="docker-config-"))
    config_path = config_dir / "config.json"
    config_path.write_text(json.dumps(combined), encoding="utf-8")
    return config_dir


def get_image_architectures(container_image: str) -> list[dict[str, Any]]:
    """Run ``get-image-architectures`` and parse the JSONL output."""
    result = subprocess_cmd.run_cmd(["get-image-architectures", container_image], check=True)
    entries = []
    for line in result.stdout.strip().splitlines():
        if line.strip():
            entries.append(json.loads(line))
    return entries


def oras_discover_referrers(reference: str, auth_file: Path) -> list[dict[str, Any]]:
    """Run ``oras discover`` and return the list of attached referrers."""
    result = subprocess_cmd.run_cmd(
        [
            "oras",
            "discover",
            "--registry-config",
            str(auth_file),
            reference,
            "--format",
            "json",
        ],
        check=False,
    )
    if result.returncode != 0:
        stderr = result.stderr.strip()
        raise RuntimeError(f"oras discover failed (exit {result.returncode}): {stderr}")
    data = json.loads(result.stdout)
    # ``oras discover --format json`` reports the attached referrer descriptors
    # under ``manifests`` (the output is an OCI image index, whose entries live
    # in ``manifests``). Some oras output shapes have instead used a top-level
    # ``referrers`` key, so accept either to stay robust across oras versions.
    return data.get("manifests") or data.get("referrers") or []


def cosign_copy(
    source: str, dest: str, docker_config_dir: Path, only: str | None = None
) -> None:
    """Run ``cosign copy -f`` with the specified Docker config."""
    subprocess_cmd.run_cmd(
        ["cosign", "copy", "-f"] + (["--only", only] if only else []) + [source, dest],
        env={"DOCKER_CONFIG": str(docker_config_dir)},
        check=True,
    )


def _discover_artifacts_with_retry(
    reference: str,
    source_auth_file: Path,
    retries: int,
) -> list[dict[str, Any]]:
    """Discover attached artifacts with retries; return list of refferers.

    On persistent failure falls back to 0 (caller uses cosign copy).
    """
    try:
        referrers = retry.retry_with_exponential_backoff(
            lambda: oras_discover_referrers(reference, source_auth_file),
            max_attempts=retries + 1,
            base_sleep_seconds=0,
        )
        logger.info("Found %d artifacts", len(referrers))
        return referrers
    except Exception:
        logger.warning("Max retries exceeded for oras discover. Falling back to cosign copy.")
        return []


def _collect_copyable_artifacts(
    references: list[str],
    source_auth_file: Path,
    retries: int,
) -> list[dict[str, Any]]:
    """Discover attached artifacts across *references* and return the copyable set.

    Cosign signatures are dropped (they are propagated separately) and the
    result is de-duplicated by digest, so the same artifact discovered on both
    the image index and a per-architecture manifest is only copied once.

    *references* should include the snapshot image reference and each
    per-architecture digest reference; roxctl and other scan reports are
    attached to the per-architecture manifests rather than the top-level image
    index, so discovering on the index alone misses them.
    """
    artifacts: list[dict[str, Any]] = []
    seen_digests: set[str] = set()
    for reference in references:
        logger.info("Checking for attached artifacts on %s", reference)
        for item in _discover_artifacts_with_retry(reference, source_auth_file, retries):
            artifact_type = item.get("artifactType") or item.get("mediaType") or ""
            if re.search(r"cosign.*signature|cosign/signature", artifact_type):
                logger.info("Skipping attached artifact (cosign signature): %s", artifact_type)
                continue
            digest = item.get("digest")
            if digest and digest in seen_digests:
                continue
            if digest:
                seen_digests.add(digest)
            artifacts.append(item)
    return artifacts


def push_image(job: PushJob) -> dict[str, str]:
    """Push a single image to a destination repository.

    Skip the push when the destination already holds the expected digest.
    Returns a dict with ``name``, ``version`` and ``url`` keys.
    """
    dest_auth_file = create_dest_auth_file(job.repository_url)
    try:
        dest_ref = f"{job.repository_url}:{job.tag}"
        destination_digest = oras_utils.oras_resolve(
            dest_ref, auth_file=dest_auth_file, check=False
        )

        image_exists = (
            destination_digest is not None and destination_digest == job.origin_digest
        )

        # When the image is already at the destination we skip the image
        # transfer, but still reconcile attachments if copying is enabled:
        # this backfills scan reports onto images released before copying was
        # turned on, and completes attachments left behind by a prior partial
        # failure. With copying disabled there is nothing to reconcile, so the
        # whole push is skipped as before.
        if image_exists and not job.copy_bundle_migrations:
            logger.info(
                "Component push skipped (source digest exists at destination): "
                "name: %s version: %s (%s)",
                job.name,
                job.version,
                job.container_image,
            )
            return {
                "name": job.name,
                "version": job.version,
                "url": dest_ref,
            }

        if image_exists:
            logger.info(
                "Image already at destination; reconciling attached artifacts only: "
                "name: %s version: %s (%s)",
                job.name,
                job.version,
                job.container_image,
            )
        else:
            logger.info(
                "Pushing component name: %s version: %s to %s:%s",
                job.name,
                job.version,
                job.repository_url,
                job.tag,
            )

        docker_config_dir = create_combined_docker_config(job.source_auth_file, dest_auth_file)
        try:
            artifacts = []
            if job.copy_bundle_migrations:
                image_base = job.container_image.split("@")[0]
                references = [job.container_image]
                references += [
                    f"{image_base}@{arch_digest}"
                    for arch_digest in job.arch_digests
                    if arch_digest and arch_digest != job.origin_digest
                ]
                artifacts = _collect_copyable_artifacts(
                    references, job.source_auth_file, job.retries
                )

            def copy_artifacts() -> None:
                logger.info(
                    "Copying %d attached artifacts for %s to %s",
                    len(artifacts),
                    job.container_image,
                    job.repository_url,
                )
                for artifact in artifacts:
                    artifact_digest = artifact.get("digest")
                    if not artifact_digest:
                        logger.warning("Skipping artifact with missing digest: %s", artifact)
                        continue
                    artifact_ref = f"{job.container_image.split('@')[0]}@{artifact_digest}"
                    dest_artifact_ref = f"{job.repository_url}@{artifact_digest}"

                    logger.info(
                        "Copying attached artifact: %s to %s",
                        artifact_ref,
                        dest_artifact_ref,
                    )
                    oras_utils.oras_cp(
                        artifact_ref,
                        dest_artifact_ref,
                        from_auth=job.source_auth_file,
                        to_auth=dest_auth_file,
                        recursive=False,
                    )

            def do_copy() -> None:
                if image_exists:
                    # Image transfer skipped (already present); only reconcile
                    # attachments.
                    if job.copy_bundle_migrations and len(artifacts) > 0:
                        copy_artifacts()
                    return
                if job.copy_bundle_migrations and len(artifacts) > 0:
                    # Copy the whole image, not a single platform. Passing a
                    # platform filter here would flatten a multi-arch index to
                    # one architecture and change its digest; the attachments
                    # are per-arch, so the full index must be preserved (this
                    # matches the ``skopeo.copy(..., all=True)`` path below).
                    oras_utils.oras_cp(
                        job.container_image,
                        dest_ref,
                        from_auth=job.source_auth_file,
                        to_auth=dest_auth_file,
                        recursive=False,
                    )
                    copy_artifacts()
                else:
                    skopeo.copy(
                        f"docker://{job.container_image}",
                        f"docker://{dest_ref}",
                        source_auth_file=job.source_auth_file,
                        dest_auth_file=dest_auth_file,
                        all=True,
                        check=True,
                    )
                    cosign_copy(
                        job.container_image, dest_ref, docker_config_dir, only="att,sbom"
                    )

            job.retry_safety_recorder.mark_unsafe_operation_started(
                "Started pushing snapshot image",
                details={"name": job.name, "reference": dest_ref},
            )
            retry.retry_with_exponential_backoff(
                do_copy,
                max_attempts=job.retries + 1,
                base_sleep_seconds=0,
            )
        finally:
            shutil.rmtree(docker_config_dir, ignore_errors=True)

        job.retry_safety_recorder.mark_unsafe_operation_completed(
            "Pushed snapshot image",
            details={"name": job.name, "reference": dest_ref},
        )
        return {
            "name": job.name,
            "version": job.version,
            "url": dest_ref,
        }
    finally:
        dest_auth_file.unlink(missing_ok=True)


def push_migration_artifact(job: MigrationJob) -> None:
    """Push a migration artifact using ``oras cp``."""
    dest_auth_file = create_dest_auth_file(job.repository_url)
    try:
        dest_ref = f"{job.repository_url}:{job.migration_tag}"
        destination_digest = oras_utils.oras_resolve(
            dest_ref, auth_file=dest_auth_file, check=False
        )

        if destination_digest is not None and destination_digest == job.migration_digest:
            logger.info(
                "Migration artifact push skipped (already exists at destination): "
                "name: %s version: %s (%s)",
                job.name,
                job.version,
                f"{job.source_repo}@{job.migration_digest}",
            )
            return

        migration_source = f"{job.source_repo}@{job.migration_digest}"
        logger.info(
            "Pushing migration artifact for component name: %s version: %s to %s:%s",
            job.name,
            job.version,
            job.repository_url,
            job.migration_tag,
        )
        job.retry_safety_recorder.mark_unsafe_operation_started(
            "Started pushing migration artifact",
            details={"name": job.name, "reference": dest_ref},
        )

        def do_copy() -> None:
            oras_utils.oras_cp(
                migration_source,
                dest_ref,
                from_auth=job.source_auth_file,
                to_auth=dest_auth_file,
            )

        retry.retry_with_exponential_backoff(
            do_copy,
            max_attempts=job.retries + 1,
            base_sleep_seconds=0,
        )
        job.retry_safety_recorder.mark_unsafe_operation_completed(
            "Pushed migration artifact",
            details={"name": job.name, "reference": dest_ref},
        )
    finally:
        dest_auth_file.unlink(missing_ok=True)


def validate_snapshot(snapshot_data: dict[str, Any]) -> None:
    """Validate that all components have tags in their repositories."""
    components = snapshot_data.get("components", [])
    for component in components:
        repositories = component.get("repositories", [])
        for repo in repositories:
            if not repo.get("tags"):
                logger.error(
                    "Snapshot content:\n%s",
                    json.dumps(snapshot_data, indent=2),
                )
                raise RuntimeError(
                    "Found components in the snapshot file that do not contain tags"
                )


@dataclass(frozen=True)
class _ResolvedComponent:
    """Result of resolving a single component's metadata before job submission."""

    name: str
    # Backward compatibility: None for old components with no version. Drop
    # the | None once every component has a version.
    version: str | None
    container_image: str
    arches: list[str]
    oses: list[str]
    arch_digests: list[str]
    origin_digest: str
    platform: str
    source_auth_file: Path
    source_repo: str
    source_container: str
    source_container_digest: str
    source_tag: str
    migration_digest: str
    migration_tag: str
    repositories: list[dict[str, Any]]


def _resolve_component(
    component: dict[str, Any],
    *,
    default_push_src: bool,
    copy_bundle_migrations: bool,
) -> _ResolvedComponent:
    """Resolve image metadata, auth, and source container for a single component."""
    container_image = component["containerImage"]
    name = component["name"]
    # Backward compatibility: use .get so components with no version work.
    # Change to component["version"] once every component has a version.
    version = component.get("version")

    source_auth_file = create_source_auth_file(container_image)

    arch_entries = get_image_architectures(container_image)
    arches = [e["platform"]["architecture"] for e in arch_entries]
    oses = [e["platform"]["os"] for e in arch_entries]
    arch_digests = [e["digest"] for e in arch_entries if e.get("digest")]

    inspect_result = skopeo.inspect(container_image, raw=True)
    if inspect_result.returncode != 0:
        stderr = inspect_result.stderr.strip()
        raise RuntimeError(f"skopeo inspect failed for {container_image}: {stderr}")

    media_type_data = json.loads(inspect_result.stdout) if inspect_result.stdout else {}
    media_type = media_type_data.get("mediaType", "")

    platform = ""
    if media_type in MULTI_ARCH_MEDIA_TYPES:
        os_name = oses[0] if oses else ""
        arch = arches[0] if arches else ""
        platform = f"{os_name}/{arch}"

    origin_digest = oras_utils.oras_resolve(
        container_image, auth_file=source_auth_file, check=False
    )
    if origin_digest is None:
        raise RuntimeError(f"Failed to resolve digest for {container_image}")

    source_repo = image_ref.repository(container_image)
    source_container = ""
    source_container_digest = ""
    source_tag = ""

    should_push_source = snapshot_helper.component_push_source_container(
        component, default_push_src
    )
    if should_push_source:
        source_tag = origin_digest.replace(":", "-") + ".src"
        source_container = f"{source_repo}:{source_tag}"
        source_container_digest = oras_utils.oras_resolve(
            source_container, auth_file=source_auth_file, check=False
        )
        if source_container_digest is None:
            raise RuntimeError(f"Source container {source_container} not found")

    migration_digest = ""
    migration_tag = ""
    if copy_bundle_migrations:
        ann_list = component.get("metadata", {}).get("annotations") or []
        ann_map = {a["name"]: a.get("value", "") for a in ann_list if "name" in a}
        migration_digest = ann_map.get("dev.konflux-ci.task.migration.digest", "")
        migration_tag = ann_map.get("dev.konflux-ci.task.migration.tag", "")
        if migration_digest and migration_tag:
            logger.info(
                "Found migration annotations for %s: digest=%s, tag=%s",
                name,
                migration_digest,
                migration_tag,
            )

    return _ResolvedComponent(
        name=name,
        version=version,
        container_image=container_image,
        arches=arches,
        oses=oses,
        arch_digests=arch_digests,
        origin_digest=origin_digest,
        platform=platform,
        source_auth_file=source_auth_file,
        source_repo=source_repo,
        source_container=source_container,
        source_container_digest=source_container_digest,
        source_tag=source_tag,
        migration_digest=migration_digest,
        migration_tag=migration_tag,
        repositories=component.get("repositories", []),
    )


def _build_component_jobs(
    resolved: _ResolvedComponent,
    *,
    retries: int,
    copy_bundle_migrations: bool,
    retry_safety_recorder: retry_safety.RetrySafetyRecorder,
) -> list[tuple[Any, PushJob | MigrationJob]]:
    """Build all push/migration jobs for a resolved component."""
    jobs: list[tuple[Any, PushJob | MigrationJob]] = []

    for repo in resolved.repositories:
        tags = repo.get("tags", [])
        repository_url = repo["url"]

        if resolved.source_container_digest:
            jobs.append(
                (
                    push_image,
                    PushJob(
                        origin_digest=resolved.source_container_digest,
                        name=resolved.name,
                        version=resolved.version,
                        container_image=resolved.source_container,
                        repository_url=repository_url,
                        tag=resolved.source_tag,
                        platform="",
                        source_auth_file=resolved.source_auth_file,
                        retries=retries,
                        copy_bundle_migrations=False,
                        retry_safety_recorder=retry_safety_recorder,
                    ),
                )
            )

        for tag in tags:
            jobs.append(
                (
                    push_image,
                    PushJob(
                        origin_digest=resolved.origin_digest,
                        name=resolved.name,
                        version=resolved.version,
                        container_image=resolved.container_image,
                        repository_url=repository_url,
                        tag=tag,
                        platform=resolved.platform,
                        source_auth_file=resolved.source_auth_file,
                        retries=retries,
                        copy_bundle_migrations=copy_bundle_migrations,
                        arch_digests=tuple(resolved.arch_digests),
                        retry_safety_recorder=retry_safety_recorder,
                    ),
                )
            )

            if resolved.source_container_digest:
                jobs.append(
                    (
                        push_image,
                        PushJob(
                            origin_digest=resolved.source_container_digest,
                            name=resolved.name,
                            version=resolved.version,
                            container_image=resolved.source_container,
                            repository_url=repository_url,
                            tag=f"{tag}-source",
                            platform="",
                            source_auth_file=resolved.source_auth_file,
                            retries=retries,
                            copy_bundle_migrations=False,
                            retry_safety_recorder=retry_safety_recorder,
                        ),
                    )
                )

        if copy_bundle_migrations and resolved.migration_digest and resolved.migration_tag:
            jobs.append(
                (
                    push_migration_artifact,
                    MigrationJob(
                        source_repo=resolved.source_repo,
                        migration_digest=resolved.migration_digest,
                        name=resolved.name,
                        version=resolved.version,
                        repository_url=repository_url,
                        migration_tag=resolved.migration_tag,
                        source_auth_file=resolved.source_auth_file,
                        retries=retries,
                        retry_safety_recorder=retry_safety_recorder,
                    ),
                )
            )

    return jobs


def _job_digest(job: PushJob | MigrationJob) -> str:
    """Return the content digest a job copies, used to key its serialization lock."""
    if isinstance(job, PushJob):
        return job.origin_digest
    return job.migration_digest


def _run_job(
    fn: Any,
    job: PushJob | MigrationJob,
    lock_for_digest: Callable[[str], threading.Lock],
) -> tuple[dict[str, str] | None, str | None]:
    """Run a single push/migration job, serialized against same-content jobs.

    Acquires a lock keyed by the job's content digest before running it, so
    that no two jobs copying the same underlying image content (whether from
    the same component or different ones) ever upload concurrently to a
    destination that does not have the content yet. Jobs with distinct
    digests run fully in parallel. Returns a ``(result, error)`` pair.
    """
    try:
        with lock_for_digest(_job_digest(job)):
            result = fn(job)
        return (result if isinstance(result, dict) else None), None
    except Exception as exc:
        message = str(exc)
        stdout = getattr(exc, "stdout", None)
        if stdout:
            message += f"\n{stdout.strip()}"
        stderr = getattr(exc, "stderr", None)
        if stderr:
            message += f"\n{stderr.strip()}"
        logger.error("Push failed: %s", message)
        return None, message


def run(
    snapshot_path: Path,
    data_path: Path,
    results_dir: Path,
    concurrent_limit: int,
    retries: int,
    copy_bundle_migrations: bool,
) -> None:
    """Push snapshot images to destination registries."""
    if not snapshot_path.is_file():
        raise RuntimeError("No valid snapshot file was provided.")
    if not data_path.is_file():
        raise RuntimeError("No data JSON was provided.")

    snapshot_data = file.load_json_dict(snapshot_path)
    data = file.load_json_dict(data_path)

    validate_snapshot(snapshot_data)
    retry_safety_recorder = retry_safety.RetrySafetyRecorder.from_env()

    default_push_src = snapshot_helper.default_push_source_container(data)
    results_json: dict[str, Any] = {"images": []}
    components = snapshot_data.get("components", [])
    component_group = snapshot_data.get("componentGroup", "")

    logger.info('Beginning "push-snapshot" for "%s"', component_group)
    memory_throttle.log_memory_throttle_status(MEMORY_THRESHOLD)

    source_auth_files: list[Path] = []
    futures: list[Any] = []
    jobs_spawned = 0

    digest_locks: dict[str, threading.Lock] = {}
    digest_locks_guard = threading.Lock()

    def _lock_for_digest(digest: str) -> threading.Lock:
        with digest_locks_guard:
            lock = digest_locks.get(digest)
            if lock is None:
                lock = threading.Lock()
                digest_locks[digest] = lock
            return lock

    def _submit_throttled(fn: Any, job: PushJob | MigrationJob) -> None:
        nonlocal jobs_spawned
        memory_throttle.wait_for_memory(MEMORY_THRESHOLD)
        futures.append(executor.submit(_run_job, fn, job, _lock_for_digest))
        jobs_spawned += 1
        if jobs_spawned % BURST_SIZE == 0:
            time.sleep(STABILIZATION_DELAY)

    try:
        with ThreadPoolExecutor(max_workers=concurrent_limit) as executor:
            for component in components:
                resolved = _resolve_component(
                    component,
                    default_push_src=default_push_src,
                    copy_bundle_migrations=copy_bundle_migrations,
                )
                source_auth_files.append(resolved.source_auth_file)

                results_json["images"].append(
                    {
                        "arches": resolved.arches,
                        "oses": resolved.oses,
                        "name": resolved.name,
                        "version": resolved.version,
                        "shasum": resolved.origin_digest,
                        "urls": [],
                    }
                )

                for fn, job in _build_component_jobs(
                    resolved,
                    retries=retries,
                    copy_bundle_migrations=copy_bundle_migrations,
                    retry_safety_recorder=retry_safety_recorder,
                ):
                    _submit_throttled(fn, job)

            push_results: list[dict[str, str]] = []
            failures: list[str] = []

            for future in as_completed(futures):
                try:
                    result, error = future.result()
                    if result is not None:
                        push_results.append(result)
                    if error is not None:
                        failures.append(error)
                except Exception as exc:
                    failures.append(str(exc))
                    logger.error("Push failed: %s", exc)

        if failures:
            raise RuntimeError(
                "One or more jobs failed. Please check the logs above for details."
            )
    finally:
        for auth_file in source_auth_files:
            auth_file.unlink(missing_ok=True)

    images_by_key = {(img["name"], img["version"]): img for img in results_json["images"]}
    for push_result in push_results:
        key = (push_result["name"], push_result["version"])
        images_by_key[key]["urls"].append(push_result["url"])

    results_dir.mkdir(parents=True, exist_ok=True)
    results_file = results_dir / "push-snapshot-results.json"
    results_file.write_text(json.dumps(results_json), encoding="utf-8")

    logger.info('Completed "push-snapshot" for "%s"', component_group)


def main() -> None:
    """Read environment variables and call ``run()``."""
    snapshot_file = os.environ.get("SNAPSHOT_FILE", "").strip()
    data_file = os.environ.get("DATA_FILE", "").strip()
    results_dir_str = os.environ.get("RESULTS_DIR", "").strip()

    if not snapshot_file:
        raise ValueError("SNAPSHOT_FILE must be set")
    if not data_file:
        raise ValueError("DATA_FILE must be set")
    if not results_dir_str:
        raise ValueError("RESULTS_DIR must be set")

    concurrent_limit = int(os.environ.get("CONCURRENT_LIMIT", "20"))
    retries = int(os.environ.get("RETRIES", "3"))
    copy_bundle_migrations = (
        os.environ.get("COPY_BUNDLE_MIGRATIONS", "false").lower() == "true"
    )

    authentication.setup_ca_cert()

    run(
        Path(snapshot_file),
        Path(data_file),
        Path(results_dir_str),
        concurrent_limit,
        retries,
        copy_bundle_migrations,
    )


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
