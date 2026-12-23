#!/usr/bin/env python3
"""Push Konflux build artifacts to artifact storage via pulp-tool.

Orchestrates ``pulp-tool transfer`` or ``update-build``.

``transfer`` passes ``--snapshot-path`` and post-copy ``--oras-cp-target`` (per-component
OCI refs) or ``--pulp-oras-cp-target`` (build-id mode). pulp-tool rewrites snapshot JSON
(``containerImage``, root ``pulpResultsOciManifest`` on side-tag). ``update-build`` reads
the component's existing ``pulp_results``
OCI ref, merges signed artifacts, and ORAS-publishes an updated manifest; it does
not take ``--snapshot-path`` and must not mutate the snapshot file.

Per component, ``transfer`` vs ``update-build`` is chosen from the
``pulpResultsOciManifest`` host (``quay.io`` vs ``packages.redhat.com``).
Field and host lists are configurable until catalog finalizes the schema.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from release_service_utils.helpers import file
from release_service_utils.helpers import retry_safety
from release_service_utils.helpers import tekton
from release_service_utils.helpers.logger import logger
from release_service_utils.helpers.subprocess_cmd import run_cmd

DEFAULT_DATA_DIR = Path("/var/workdir/release")
ROK_ACCESS_PATH = Path("/etc/rok-access")
DEFAULT_FILES_BASE_PATH = Path("/var/workdir/results")

# TODO(catalog): replace defaults when E1-T3 snapshot schema is final.
DEFAULT_COMPONENT_PULP_REF_FIELD = "pulpResultsOciManifest"
DEFAULT_PROMOTED_FIELD = "source_pulp_href"
DEFAULT_RELEASE_ARTIFACT_HOSTS = ("packages.redhat.com",)
DEFAULT_BUILD_ARTIFACT_HOSTS = ("quay.io",)


_FALSEY_ENV = frozenset({"0", "false", "no", "off"})
_TRUTHY_ENV = frozenset({"1", "true", "yes", "on"})


@dataclass(frozen=True)
class RunConfig:
    """Tekton-driven settings for pulp-tool transfer / update-build."""

    oras_cp_target: str
    use_pulp_oras_cp_target: bool
    oci_storage: str
    side_tag: str
    source_pulp_config: Path | None
    files_base_path: Path
    component_pulp_ref_field: str
    promoted_field: str
    release_artifact_hosts: tuple[str, ...]
    build_artifact_hosts: tuple[str, ...]
    artifact_results_url: Path | None
    artifact_results_digest: Path | None
    pulp_results_json: str


def _optional_env(name: str) -> str:
    value = os.environ.get(name)
    if value is None:
        return ""
    return str(value).strip()


def _optional_path_env(name: str) -> Path | None:
    value = _optional_env(name)
    return Path(value) if value else None


def _env_flag(name: str) -> bool:
    value = _optional_env(name).lower()
    if not value:
        return False
    if value in _FALSEY_ENV:
        return False
    if value in _TRUTHY_ENV:
        return True
    return True


def _resolve_transfer_oci_copy_from_env() -> tuple[str, bool]:
    """Parse Tekton env for post-transfer ``oras cp`` (mutually exclusive modes)."""
    oras_cp_target = _optional_env("PARAM_ORAS_CP_TARGET")
    use_pulp_flag = _env_flag("PARAM_USE_PULP_ORAS_CP_TARGET")
    legacy = _optional_env("PARAM_PULP_ORAS_CP_TARGET")
    if legacy:
        lowered = legacy.lower()
        if lowered in _TRUTHY_ENV:
            use_pulp_flag = True
        elif lowered not in _FALSEY_ENV and not oras_cp_target:
            # Historical catalog name: value is ``--oras-cp-target``, not the boolean flag.
            oras_cp_target = legacy
    if oras_cp_target and use_pulp_flag:
        raise ValueError(
            "PARAM_ORAS_CP_TARGET and PARAM_USE_PULP_ORAS_CP_TARGET are mutually exclusive"
        )
    return oras_cp_target, use_pulp_flag


def _parse_host_list(raw: str, default: tuple[str, ...]) -> tuple[str, ...]:
    """Parse a comma-separated host list from Tekton env."""
    stripped = raw.strip()
    if not stripped:
        return default
    return tuple(part.strip().lower() for part in stripped.split(",") if part.strip())


def run_config_from_env() -> RunConfig:
    """Build ``RunConfig`` from Tekton-injected environment variables."""
    url_path = _optional_path_env("RESULT_PULP_MANIFEST_URL")
    if url_path is None:
        url_path = _optional_path_env("PARAM_ARTIFACT_RESULTS_URL")
    digest_path = _optional_path_env("RESULT_PULP_MANIFEST_DIGEST")
    if digest_path is None:
        digest_path = _optional_path_env("PARAM_ARTIFACT_RESULTS_DIGEST")

    source_cfg = _optional_path_env("PARAM_SOURCE_PULP_CONFIG")
    files_base = _optional_path_env("PARAM_FILES_BASE_PATH")
    oras_cp_target, use_pulp_oras_cp_target = _resolve_transfer_oci_copy_from_env()
    return RunConfig(
        oras_cp_target=oras_cp_target,
        use_pulp_oras_cp_target=use_pulp_oras_cp_target,
        oci_storage=_optional_env("PARAM_OCI_STORAGE"),
        side_tag=_optional_env("PARAM_SIDE_TAG"),
        source_pulp_config=source_cfg,
        files_base_path=Path(files_base) if files_base else DEFAULT_FILES_BASE_PATH,
        component_pulp_ref_field=_optional_env("PARAM_COMPONENT_PULP_REF_FIELD")
        or DEFAULT_COMPONENT_PULP_REF_FIELD,
        promoted_field=_optional_env("PARAM_PROMOTED_FIELD") or DEFAULT_PROMOTED_FIELD,
        release_artifact_hosts=_parse_host_list(
            _optional_env("PARAM_RELEASE_ARTIFACT_HOSTS"),
            DEFAULT_RELEASE_ARTIFACT_HOSTS,
        ),
        build_artifact_hosts=_parse_host_list(
            _optional_env("PARAM_BUILD_ARTIFACT_HOSTS"),
            DEFAULT_BUILD_ARTIFACT_HOSTS,
        ),
        artifact_results_url=url_path,
        artifact_results_digest=digest_path,
        pulp_results_json=_optional_env("PARAM_PULP_RESULTS_JSON"),
    )


def should_skip_storage(data: dict[str, Any], rok_access_path: Path) -> bool:
    """Return True when artifact storage work should be skipped."""
    config_file = rok_access_path / "cli.toml"
    if not config_file.is_file():
        logger.info("No rok-access config found at %s, skipping", config_file)
        return True

    koji_import_draft = data.get("pushOptions", {}).get("koji_import_draft", False)
    if koji_import_draft is False:
        logger.info("Draft build — skipping Artifact Storage (koji_import_draft is False)")
        return True
    return False


def _component_ref(component: dict[str, Any], field: str) -> str:
    value = component.get(field)
    if value is None:
        return ""
    return str(value).strip()


def _artifact_reference_host(ref: str) -> str:
    """Return the registry or URL host for a pulp_results OCI ref or HTTPS location."""
    value = ref.strip()
    if not value:
        return ""
    if value.startswith(("http://", "https://")):
        return (urlparse(value).hostname or "").lower()
    host_part = value.split("/", 1)[0]
    if "@" in host_part:
        host_part = host_part.split("@", 1)[0]
    return host_part.split(":", 1)[0].lower()


def _host_in_list(host: str, allowed: tuple[str, ...]) -> bool:
    """Return True when *host* equals or is a subdomain of an entry in *allowed*."""
    normalized = host.lower()
    for entry in allowed:
        if normalized == entry or normalized.endswith(f".{entry}"):
            return True
    return False


def uses_update_build(component: dict[str, Any], config: RunConfig) -> bool:
    """Return True when the component should run ``update-build`` instead of ``transfer``.

    Draft builds promoted from a build namespace usually still reference ``quay.io``
    for ``pulpResultsOciManifest`` and need a full ``transfer``. Components already
    on release artifact storage (``packages.redhat.com``) should use ``update-build``
    to attach signed artifacts to the existing ``pulp_results`` OCI object.
    """
    ref = _component_ref(component, config.component_pulp_ref_field)
    host = _artifact_reference_host(ref)
    if host:
        if _host_in_list(host, config.release_artifact_hosts):
            return True
        if _host_in_list(host, config.build_artifact_hosts):
            return False
        logger.warning(
            "Unknown pulp_results host %r on component %r; defaulting to transfer",
            host,
            component.get("name"),
        )
        return False

    if _component_ref(component, config.promoted_field):
        logger.info(
            "Component %r has %s but no %s; using update-build",
            component.get("name"),
            config.promoted_field,
            config.component_pulp_ref_field,
        )
        return True
    return False


def _artifact_results_arg(config: RunConfig) -> str | None:
    if config.artifact_results_url is None or config.artifact_results_digest is None:
        return None
    return f"{config.artifact_results_url},{config.artifact_results_digest}"


def _transfer_post_copy_mode(
    config: RunConfig,
    *,
    use_artifact_location: bool,
) -> tuple[bool, str]:
    """
    Resolve post-transfer OCI copy for ``transfer``.

    pulp-tool 1.4: ``--pulp-oras-cp-target`` is a flag (Pulp ``namespace/oci/build-id``).
    Per-component ``--artifact-location`` cannot be combined with global ``--build-id`` /
    ``--namespace``; use ``--oras-cp-target`` (Konflux ``ociStorage``) instead.
    """
    oras_target = config.oras_cp_target.strip()
    if config.use_pulp_oras_cp_target:
        if oras_target:
            raise ValueError("internal error: pulp-oras-cp and oras-cp-target both set")
        if use_artifact_location:
            raise ValueError(
                "PARAM_USE_PULP_ORAS_CP_TARGET cannot be used with per-component "
                "OCI refs; set PARAM_ORAS_CP_TARGET or PARAM_OCI_STORAGE for --oras-cp-target"
            )
        return True, ""
    if oras_target:
        return False, oras_target
    oci_storage = config.oci_storage.strip()
    if use_artifact_location:
        if not oci_storage:
            raise ValueError(
                "PARAM_OCI_STORAGE or PARAM_ORAS_CP_TARGET is required for transfer "
                "when components use OCI pulp_results refs"
            )
        return False, oci_storage
    if oci_storage:
        return False, oci_storage
    raise ValueError(
        "Set PARAM_USE_PULP_ORAS_CP_TARGET=true, PARAM_ORAS_CP_TARGET, or PARAM_OCI_STORAGE "
        "for pulp-tool transfer post-copy"
    )


def build_transfer_command(
    *,
    config_file: Path,
    snapshot_build_id: str,
    snapshot_namespace: str,
    snapshot_path: Path,
    config: RunConfig,
    artifact_location: str,
) -> list[str]:
    """Assemble argv for ``pulp-tool transfer``."""
    artifact_loc = artifact_location.strip()
    use_artifact_location = bool(artifact_loc)
    use_pulp_oras_cp, oras_cp_target = _transfer_post_copy_mode(
        config,
        use_artifact_location=use_artifact_location,
    )

    cmd: list[str] = [
        "pulp-tool",
        "--config",
        str(config_file),
    ]
    if not use_artifact_location:
        cmd.extend(
            [
                "--build-id",
                snapshot_build_id,
                "--namespace",
                snapshot_namespace,
            ]
        )
    cmd.extend(
        [
            "transfer",
            "--content-types",
            "rpm,log,sbom",
            "--snapshot-path",
            str(snapshot_path),
        ]
    )
    if use_pulp_oras_cp:
        cmd.append("--pulp-oras-cp-target")
    else:
        cmd.extend(["--oras-cp-target", oras_cp_target])
    if config.source_pulp_config is not None:
        cmd.extend(["--source-config", str(config.source_pulp_config)])
    if use_artifact_location:
        cmd.extend(["--artifact-location", artifact_loc])
    if config.side_tag:
        if not config.oci_storage:
            raise ValueError("PARAM_OCI_STORAGE must be set when PARAM_SIDE_TAG is set")
        cmd.extend(["--side-tag", config.side_tag, "--oci-storage", config.oci_storage])
    artifact_results = _artifact_results_arg(config)
    if artifact_results:
        cmd.extend(["--artifact-results", artifact_results])
    elif config.side_tag:
        raise ValueError(
            "RESULT_PULP_MANIFEST_URL and RESULT_PULP_MANIFEST_DIGEST must be set "
            "when PARAM_SIDE_TAG is set"
        )
    return cmd


def build_update_build_command(
    *,
    config_file: Path,
    snapshot_build_id: str,
    snapshot_namespace: str,
    config: RunConfig,
    results_json: str,
) -> list[str]:
    """Assemble argv for ``pulp-tool update-build`` (no ``--snapshot-path``).

    Uses ``--results-json`` as the current ``pulp_results.json`` OCI object; output
    goes to ``--artifact-results`` Tekton files only.
    """
    if not config.oci_storage:
        raise ValueError("PARAM_OCI_STORAGE must be set for pulp-tool update-build")
    artifact_results = _artifact_results_arg(config)
    if not artifact_results:
        raise ValueError(
            "RESULT_PULP_MANIFEST_URL and RESULT_PULP_MANIFEST_DIGEST must be set "
            "for pulp-tool update-build"
        )
    if not results_json:
        raise ValueError("pulp_results ref must be set for update-build")

    return [
        "pulp-tool",
        "--config",
        str(config_file),
        "--build-id",
        snapshot_build_id,
        "--namespace",
        snapshot_namespace,
        "update-build",
        "--results-json",
        results_json,
        "--files-base-path",
        str(config.files_base_path),
        "--artifact-results",
        artifact_results,
        "--oci-storage",
        config.oci_storage,
    ]


def run_pulp_transfer(
    *,
    config_file: Path,
    snapshot_path: Path,
    component: dict[str, Any],
    snapshot_build_id: str,
    snapshot_namespace: str,
    config: RunConfig,
    retry_safety_recorder: retry_safety.RetrySafetyRecorder,
) -> None:
    """Run ``pulp-tool transfer`` for one snapshot component."""
    artifact_location = _component_ref(component, config.component_pulp_ref_field)
    cmd = build_transfer_command(
        config_file=config_file,
        snapshot_build_id=snapshot_build_id,
        snapshot_namespace=snapshot_namespace,
        snapshot_path=snapshot_path,
        config=config,
        artifact_location=artifact_location,
    )
    retry_safety_recorder.mark_unsafe_operation_started(
        "Started pulp-tool transfer to artifact storage",
        details={
            "snapshot_build_id": snapshot_build_id,
            "component": component.get("name"),
        },
    )
    run_cmd(cmd)
    retry_safety_recorder.mark_unsafe_operation_completed(
        "Completed pulp-tool transfer to artifact storage",
        details={
            "snapshot_build_id": snapshot_build_id,
            "component": component.get("name"),
        },
    )


def run_pulp_update_build(
    *,
    config_file: Path,
    component: dict[str, Any],
    snapshot_build_id: str,
    snapshot_namespace: str,
    config: RunConfig,
    retry_safety_recorder: retry_safety.RetrySafetyRecorder,
) -> None:
    """Run ``pulp-tool update-build`` for one promoted snapshot component."""
    results_json = config.pulp_results_json or _component_ref(
        component, config.component_pulp_ref_field
    )
    cmd = build_update_build_command(
        config_file=config_file,
        snapshot_build_id=snapshot_build_id,
        snapshot_namespace=snapshot_namespace,
        config=config,
        results_json=results_json,
    )
    retry_safety_recorder.mark_unsafe_operation_started(
        "Started pulp-tool update-build",
        details={
            "snapshot_build_id": snapshot_build_id,
            "component": component.get("name"),
        },
    )
    run_cmd(cmd)
    retry_safety_recorder.mark_unsafe_operation_completed(
        "Completed pulp-tool update-build",
        details={
            "snapshot_build_id": snapshot_build_id,
            "component": component.get("name"),
        },
    )


def run(
    *,
    data_dir: Path,
    snapshot_path: str,
    data_path: str,
    snapshot_build_id: str,
    snapshot_namespace: str,
    rok_access_path: Path,
    config: RunConfig | None = None,
) -> None:
    """Transfer or update-build artifacts in ROK storage.

    Only ``transfer`` mutates snapshot JSON (via pulp-tool ``--snapshot-path``).
    """
    snapshot_file = file.resolve_path_under_base(data_dir, snapshot_path)
    data_file = file.resolve_path_under_base(data_dir, data_path)
    cfg = config if config is not None else run_config_from_env()
    retry_safety_recorder = retry_safety.RetrySafetyRecorder.from_env()

    data = file.load_json_dict(data_file)
    if should_skip_storage(data, rok_access_path):
        return

    snapshot = file.load_json_dict(snapshot_file)
    components = snapshot.get("components", [])
    if not isinstance(components, list):
        raise TypeError("snapshot field 'components' must be an array")

    logger.info("Processing %d component(s) for artifact storage", len(components))
    config_file = rok_access_path / "cli.toml"

    for entry in components:
        if not isinstance(entry, dict):
            raise TypeError("Each snapshot component must be an object")
        if uses_update_build(entry, cfg):
            run_pulp_update_build(
                config_file=config_file,
                component=entry,
                snapshot_build_id=snapshot_build_id,
                snapshot_namespace=snapshot_namespace,
                config=cfg,
                retry_safety_recorder=retry_safety_recorder,
            )
        else:
            run_pulp_transfer(
                config_file=config_file,
                snapshot_path=snapshot_file,
                component=entry,
                snapshot_build_id=snapshot_build_id,
                snapshot_namespace=snapshot_namespace,
                config=cfg,
                retry_safety_recorder=retry_safety_recorder,
            )

    component_group = snapshot.get("componentGroup", "")
    logger.info('Completed push-artifacts-to-storage for "%s"', component_group)


def main() -> int:
    """Read Tekton env vars and run the push workflow."""
    data_dir = file.path_from_env_variable("PARAM_DATA_DIR", str(DEFAULT_DATA_DIR))
    snapshot_path = tekton.require_env("PARAM_SNAPSHOT_PATH")
    data_path = tekton.require_env("PARAM_DATA_PATH")
    snapshot_build_id = tekton.require_env("PARAM_SNAPSHOT_BUILD_ID")
    snapshot_namespace = tekton.require_env("PARAM_SNAPSHOT_NAMESPACE")

    run(
        data_dir=data_dir,
        snapshot_path=snapshot_path,
        data_path=data_path,
        snapshot_build_id=snapshot_build_id,
        snapshot_namespace=snapshot_namespace,
        rok_access_path=ROK_ACCESS_PATH,
    )

    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
