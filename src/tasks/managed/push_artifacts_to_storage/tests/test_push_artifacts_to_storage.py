"""Tests for ``push_artifacts_to_storage``."""

from __future__ import annotations

import json
import logging
import runpy
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

from release_service_utils.tasks.managed.push_artifacts_to_storage import (
    push_artifacts_to_storage,
)
import pytest

TASK = (
    "release_service_utils.tasks.managed"
    ".push_artifacts_to_storage.push_artifacts_to_storage"
)


@pytest.fixture
def release_log_caplog(
    caplog: pytest.LogCaptureFixture,
) -> pytest.LogCaptureFixture:
    """Allow caplog to capture records from the ``release`` logger."""
    release_logger = logging.getLogger("release")
    release_logger.propagate = True
    yield caplog
    release_logger.propagate = False


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def _make_snapshot(components: list[dict[str, Any]]) -> dict[str, Any]:
    return {"components": components, "componentGroup": "test-group"}


def _make_data(koji_import_draft: bool | None = None) -> dict[str, Any]:
    data: dict[str, Any] = {}
    if koji_import_draft is not None:
        data["pushOptions"] = {"koji_import_draft": koji_import_draft}
    return data


def _make_config(
    tmp_path: Path,
    *,
    side_tag: str = "",
    oras_cp_target: str = "quay.io/org/ta",
    use_pulp_oras_cp_target: bool = False,
    oci_storage: str = "quay.io/org/ta",
) -> push_artifacts_to_storage.RunConfig:
    url_result = tmp_path / "pulp-url"
    digest_result = tmp_path / "pulp-digest"
    url_result.write_text("quay.io/org/manifest", encoding="utf-8")
    digest_result.write_text("sha256:abc", encoding="utf-8")
    return push_artifacts_to_storage.RunConfig(
        oras_cp_target=oras_cp_target,
        use_pulp_oras_cp_target=use_pulp_oras_cp_target,
        oci_storage=oci_storage,
        side_tag=side_tag,
        source_pulp_config=None,
        files_base_path=tmp_path / "results",
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=url_result,
        artifact_results_digest=digest_result,
        pulp_results_json="",
    )


def _setup_files(
    tmp_path: Path,
    *,
    snapshot: dict[str, Any] | None = None,
    data: dict[str, Any] | None = None,
    create_cli_toml: bool = False,
) -> tuple[Path, Path, Path]:
    """Create data_dir, rok_access_path and write fixture files."""
    data_dir = tmp_path / "release"
    rok_access_path = tmp_path / "rok-access"
    rok_access_path.mkdir(parents=True)

    if snapshot is not None:
        _write_json(data_dir / "snapshot.json", snapshot)
    if data is not None:
        _write_json(data_dir / "data.json", data)
    if create_cli_toml:
        (rok_access_path / "cli.toml").write_text("[config]", encoding="utf-8")

    return data_dir, rok_access_path, data_dir


@patch(f"{TASK}.run_cmd")
def test_happy_path_transfer(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Run pulp-tool transfer per component with oras-cp-target and artifact-location."""
    snapshot = _make_snapshot(
        [
            {
                "name": "app1",
                "containerImage": "quay.io/app1@sha256:aaa",
                "pulpResultsOciManifest": "quay.io/build@sha256:111",
            },
            {
                "name": "app2",
                "containerImage": "quay.io/app2@sha256:bbb",
                "pulpResultsOciManifest": "quay.io/build@sha256:222",
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    config = _make_config(tmp_path)
    snapshot_text_before = (data_dir / "snapshot.json").read_text(encoding="utf-8")
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=config,
    )

    assert (data_dir / "snapshot.json").read_text(encoding="utf-8") == snapshot_text_before
    assert mock_run_cmd.call_count == 2
    for call in mock_run_cmd.call_args_list:
        cmd = call.args[0]
        assert "transfer" in cmd
        assert "--oras-cp-target" in cmd
        assert "quay.io/org/ta" in cmd
        assert "--artifact-location" in cmd
        assert "--pulp-oras-cp-target" not in cmd
        assert "--build-id" not in cmd
        assert "--snapshot-path" in cmd
        assert str(data_dir / "snapshot.json") in cmd


@patch(f"{TASK}.run_cmd")
def test_transfer_pulp_oras_cp_without_artifact_location(
    mock_run_cmd: MagicMock,
    tmp_path: Path,
) -> None:
    """Build-id transfer uses boolean --pulp-oras-cp-target (no --artifact-location)."""
    snapshot = _make_snapshot(
        [
            {
                "name": "app",
                "containerImage": "quay.io/app@sha256:aaa",
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=True,
        oci_storage="",
        side_tag="",
        source_pulp_config=None,
        files_base_path=tmp_path / "results",
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=config,
    )

    cmd = mock_run_cmd.call_args.args[0]
    assert "--pulp-oras-cp-target" in cmd
    assert "--oras-cp-target" not in cmd
    assert "--artifact-location" not in cmd
    assert "--build-id" in cmd
    assert "build-123" in cmd
    assert "--namespace" in cmd
    assert "test-ns" in cmd


@patch(f"{TASK}.run_cmd")
def test_transfer_includes_side_tag(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Side-tag promotion passes --side-tag and --oci-storage."""
    snapshot = _make_snapshot(
        [
            {
                "name": "app",
                "pulpResultsOciManifest": "quay.io/build@sha256:111",
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    config = _make_config(tmp_path, side_tag="my-tag")
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=config,
    )

    cmd = mock_run_cmd.call_args.args[0]
    assert "--side-tag" in cmd
    assert "my-tag" in cmd
    assert "--oci-storage" in cmd


@patch(f"{TASK}.run_cmd")
def test_update_build_path(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Components on packages.redhat.com use update-build instead of transfer."""
    snapshot = _make_snapshot(
        [
            {
                "name": "app",
                "pulpResultsOciManifest": ("packages.redhat.com/my-ns/oci/build@sha256:dead"),
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    config = _make_config(tmp_path)
    snapshot_text_before = (data_dir / "snapshot.json").read_text(encoding="utf-8")
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=config,
    )

    cmd = mock_run_cmd.call_args.args[0]
    assert "update-build" in cmd
    assert "packages.redhat.com/my-ns/oci/build@sha256:dead" in cmd
    assert "--pulp-oras-cp-target" not in cmd
    assert "--snapshot-path" not in cmd
    assert (data_dir / "snapshot.json").read_text(encoding="utf-8") == snapshot_text_before


@patch(f"{TASK}.run_cmd")
def test_missing_cli_toml_skips_push(
    mock_run_cmd: MagicMock,
    tmp_path: Path,
    release_log_caplog: pytest.LogCaptureFixture,
) -> None:
    """Storage is skipped when cli.toml is absent."""
    snapshot = _make_snapshot([{"containerImage": "quay.io/app@sha256:aaa"}])
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=False
    )

    with release_log_caplog.at_level(logging.INFO, logger="release"):
        push_artifacts_to_storage.run(
            data_dir=data_dir,
            snapshot_path="snapshot.json",
            data_path="data.json",
            snapshot_build_id="build-123",
            snapshot_namespace="test-ns",
            rok_access_path=rok_access_path,
            config=_make_config(tmp_path),
        )

    mock_run_cmd.assert_not_called()
    assert "skipping" in release_log_caplog.text.lower()


@patch(f"{TASK}.run_cmd")
def test_koji_import_draft_false_skips_push(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Push is skipped when koji_import_draft is explicitly false."""
    snapshot = _make_snapshot([{"containerImage": "quay.io/app@sha256:aaa"}])
    data = _make_data(False)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=_make_config(tmp_path),
    )

    mock_run_cmd.assert_not_called()


@patch(f"{TASK}.run_cmd")
def test_koji_import_draft_missing_skips_push(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Push is skipped when koji_import_draft key is absent."""
    snapshot = _make_snapshot([{"containerImage": "quay.io/app@sha256:aaa"}])
    data: dict[str, Any] = {}
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=_make_config(tmp_path),
    )

    mock_run_cmd.assert_not_called()


@patch(f"{TASK}.run_cmd")
@patch(f"{TASK}.retry_safety.RetrySafetyRecorder")
def test_retry_safety_wraps_transfer(
    mock_recorder_cls: MagicMock,
    mock_run_cmd: MagicMock,
    tmp_path: Path,
) -> None:
    """Unsafe operation markers fire around pulp-tool transfer."""
    recorder = MagicMock()
    mock_recorder_cls.from_env.return_value = recorder
    snapshot = _make_snapshot(
        [{"name": "app", "pulpResultsOciManifest": "quay.io/x@sha256:y"}]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=_make_config(tmp_path),
    )

    recorder.mark_unsafe_operation_started.assert_called()
    recorder.mark_unsafe_operation_completed.assert_called()


# ---------------------------------------------------------------------------
# Command builders (pulp-tool argv alignment)
# ---------------------------------------------------------------------------


def _transfer_argv(**kwargs: Any) -> list[str]:
    """Build a transfer command with minimal defaults for unit tests."""
    defaults: dict[str, Any] = {
        "config_file": Path("/etc/rok-access/cli.toml"),
        "snapshot_build_id": "build-1",
        "snapshot_namespace": "ns-1",
        "snapshot_path": Path("/var/workdir/release/snapshot.json"),
        "config": push_artifacts_to_storage.RunConfig(
            oras_cp_target="quay.io/org/ta",
            use_pulp_oras_cp_target=False,
            oci_storage="quay.io/org/storage",
            side_tag="",
            source_pulp_config=None,
            files_base_path=Path("/var/workdir/results"),
            component_pulp_ref_field="pulpResultsOciManifest",
            promoted_field="source_pulp_href",
            release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
            build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
            artifact_results_url=None,
            artifact_results_digest=None,
            pulp_results_json="",
        ),
        "artifact_location": "quay.io/manifest@sha256:abc",
    }
    defaults.update(kwargs)
    return push_artifacts_to_storage.build_transfer_command(**defaults)


def test_build_transfer_command_includes_expected_flags(tmp_path: Path) -> None:
    """Transfer argv lists content types, config path, and per-component artifact ref."""
    url = tmp_path / "url"
    digest = tmp_path / "digest"
    source_cfg = tmp_path / "source.toml"
    source_cfg.write_text("[source]", encoding="utf-8")
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="reg.example/ta",
        use_pulp_oras_cp_target=False,
        oci_storage="reg.example/storage",
        side_tag="",
        source_pulp_config=source_cfg,
        files_base_path=tmp_path / "results",
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=url,
        artifact_results_digest=digest,
        pulp_results_json="",
    )
    cmd = push_artifacts_to_storage.build_transfer_command(
        config_file=Path("/rok/cli.toml"),
        snapshot_build_id="b",
        snapshot_namespace="n",
        snapshot_path=Path("/data/snapshot.json"),
        config=config,
        artifact_location="quay.io/res@sha256:111",
    )

    assert cmd[:3] == ["pulp-tool", "--config", "/rok/cli.toml"]
    assert cmd[3] == "transfer"
    assert "--content-types" in cmd
    idx = cmd.index("--content-types")
    assert cmd[idx + 1] == "rpm,log,sbom"
    assert "--oras-cp-target" in cmd
    assert "reg.example/ta" in cmd
    assert "--snapshot-path" in cmd
    assert "/data/snapshot.json" in cmd
    assert "--source-config" in cmd
    assert str(source_cfg) in cmd
    assert "--artifact-location" in cmd
    assert "quay.io/res@sha256:111" in cmd
    assert "--artifact-results" in cmd
    assert f"{url},{digest}" in cmd
    assert "--build-id" not in cmd


def test_build_transfer_uses_oci_storage_when_oras_cp_target_empty() -> None:
    """Per-component OCI refs fall back to PARAM_OCI_STORAGE for --oras-cp-target."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=False,
        oci_storage="quay.io/fallback",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    cmd = _transfer_argv(config=config, artifact_location="quay.io/x@sha256:y")

    oras_idx = cmd.index("--oras-cp-target")
    assert cmd[oras_idx + 1] == "quay.io/fallback"


@pytest.mark.parametrize(
    ("oras_cp", "use_pulp", "artifact_loc", "expect"),
    [
        ("", True, "", ("--pulp-oras-cp-target", True)),
        ("quay.io/t", False, "quay.io/a@sha256:1", ("--oras-cp-target", "quay.io/t")),
    ],
)
def test_build_transfer_post_copy_modes(
    oras_cp: str,
    use_pulp: bool,
    artifact_loc: str,
    expect: tuple[str, str | bool],
) -> None:
    """Post-copy flag vs value matches pulp-tool 1.4 semantics."""
    flag_or_opt, expected_value = expect
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target=oras_cp,
        use_pulp_oras_cp_target=use_pulp,
        oci_storage="quay.io/storage",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    cmd = _transfer_argv(config=config, artifact_location=artifact_loc)
    assert flag_or_opt in cmd
    if isinstance(expected_value, str):
        idx = cmd.index(flag_or_opt)
        assert cmd[idx + 1] == expected_value


def test_build_transfer_rejects_pulp_flag_with_artifact_location() -> None:
    """pulp-oras-cp-target cannot be combined with per-component artifact-location."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=True,
        oci_storage="",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    with pytest.raises(ValueError, match="PARAM_USE_PULP_ORAS_CP_TARGET"):
        _transfer_argv(config=config, artifact_location="quay.io/a@sha256:1")


def test_build_transfer_side_tag_requires_artifact_results(tmp_path: Path) -> None:
    """Side-tag transfer requires Tekton artifact result paths."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="quay.io/t",
        use_pulp_oras_cp_target=False,
        oci_storage="quay.io/s",
        side_tag="tag-1",
        source_pulp_config=None,
        files_base_path=tmp_path,
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    with pytest.raises(ValueError, match="RESULT_PULP_MANIFEST"):
        _transfer_argv(config=config)


def test_build_update_build_command_full_argv(tmp_path: Path) -> None:
    """update-build passes results-json, files-base-path, artifact-results, oci-storage."""
    url = tmp_path / "u"
    digest = tmp_path / "d"
    files_base = tmp_path / "files"
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=False,
        oci_storage="quay.io/store",
        side_tag="",
        source_pulp_config=None,
        files_base_path=files_base,
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=url,
        artifact_results_digest=digest,
        pulp_results_json="",
    )
    cmd = push_artifacts_to_storage.build_update_build_command(
        config_file=Path("/rok/cli.toml"),
        snapshot_build_id="build-99",
        snapshot_namespace="my-ns",
        config=config,
        results_json="quay.io/old@sha256:beef",
    )

    assert "update-build" in cmd
    assert "--build-id" in cmd and "build-99" in cmd
    assert "--namespace" in cmd and "my-ns" in cmd
    assert "--results-json" in cmd
    assert "quay.io/old@sha256:beef" in cmd
    assert "--files-base-path" in cmd and str(files_base) in cmd
    assert "--oci-storage" in cmd and "quay.io/store" in cmd
    assert f"{url},{digest}" in cmd
    assert "--snapshot-path" not in cmd


@pytest.mark.parametrize(
    "missing_field",
    ["oci_storage", "artifact_results", "results_json"],
)
def test_build_update_build_validation(missing_field: str, tmp_path: Path) -> None:
    """update-build raises when required pulp-tool inputs are absent."""
    url = tmp_path / "u"
    digest = tmp_path / "d"
    kwargs: dict[str, Any] = {
        "oras_cp_target": "",
        "use_pulp_oras_cp_target": False,
        "oci_storage": "quay.io/s",
        "side_tag": "",
        "source_pulp_config": None,
        "files_base_path": tmp_path,
        "component_pulp_ref_field": "pulpResultsOciManifest",
        "promoted_field": "source_pulp_href",
        "release_artifact_hosts": push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        "build_artifact_hosts": push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        "artifact_results_url": url,
        "artifact_results_digest": digest,
        "pulp_results_json": "",
    }
    results_json = "quay.io/r@sha256:1"
    if missing_field == "oci_storage":
        kwargs["oci_storage"] = ""
    elif missing_field == "artifact_results":
        kwargs["artifact_results_url"] = None
    elif missing_field == "results_json":
        results_json = ""

    config = push_artifacts_to_storage.RunConfig(**kwargs)
    with pytest.raises(ValueError):
        push_artifacts_to_storage.build_update_build_command(
            config_file=Path("/rok/cli.toml"),
            snapshot_build_id="b",
            snapshot_namespace="n",
            config=config,
            results_json=results_json,
        )


# ---------------------------------------------------------------------------
# run_config_from_env / env aliases
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("env", "expected_oras", "expected_pulp_flag"),
    [
        ({"PARAM_ORAS_CP_TARGET": "quay.io/a"}, "quay.io/a", False),
        ({"PARAM_USE_PULP_ORAS_CP_TARGET": "true"}, "", True),
        ({"PARAM_PULP_ORAS_CP_TARGET": "quay.io/legacy"}, "quay.io/legacy", False),
        ({"PARAM_PULP_ORAS_CP_TARGET": "true"}, "", True),
        ({"PARAM_PULP_ORAS_CP_TARGET": "false"}, "", False),
    ],
)
def test_run_config_from_env_oci_copy_parsing(
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
    expected_oras: str,
    expected_pulp_flag: bool,
) -> None:
    """Tekton env vars map to transfer post-copy mode."""
    for key in (
        "PARAM_ORAS_CP_TARGET",
        "PARAM_USE_PULP_ORAS_CP_TARGET",
        "PARAM_PULP_ORAS_CP_TARGET",
        "RESULT_PULP_MANIFEST_URL",
        "PARAM_ARTIFACT_RESULTS_URL",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    cfg = push_artifacts_to_storage.run_config_from_env()
    assert cfg.oras_cp_target == expected_oras
    assert cfg.use_pulp_oras_cp_target is expected_pulp_flag


def test_run_config_artifact_results_aliases(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """RESULT_* paths win; PARAM_ARTIFACT_RESULTS_* are fallbacks."""
    url = tmp_path / "primary-url"
    digest = tmp_path / "primary-digest"
    fallback_url = tmp_path / "fallback-url"
    fallback_digest = tmp_path / "fallback-digest"
    monkeypatch.delenv("RESULT_PULP_MANIFEST_URL", raising=False)
    monkeypatch.delenv("RESULT_PULP_MANIFEST_DIGEST", raising=False)
    monkeypatch.setenv("PARAM_ARTIFACT_RESULTS_URL", str(fallback_url))
    monkeypatch.setenv("PARAM_ARTIFACT_RESULTS_DIGEST", str(fallback_digest))

    cfg = push_artifacts_to_storage.run_config_from_env()
    assert cfg.artifact_results_url == fallback_url
    assert cfg.artifact_results_digest == fallback_digest

    monkeypatch.setenv("RESULT_PULP_MANIFEST_URL", str(url))
    monkeypatch.setenv("RESULT_PULP_MANIFEST_DIGEST", str(digest))
    cfg2 = push_artifacts_to_storage.run_config_from_env()
    assert cfg2.artifact_results_url == url
    assert cfg2.artifact_results_digest == digest


def test_run_config_from_env_mutually_exclusive_oci_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PARAM_ORAS_CP_TARGET and PARAM_USE_PULP_ORAS_CP_TARGET cannot both be set."""
    monkeypatch.setenv("PARAM_ORAS_CP_TARGET", "quay.io/x")
    monkeypatch.setenv("PARAM_USE_PULP_ORAS_CP_TARGET", "true")
    with pytest.raises(ValueError, match="mutually exclusive"):
        push_artifacts_to_storage.run_config_from_env()


# ---------------------------------------------------------------------------
# Routing, helpers, and integration edges
# ---------------------------------------------------------------------------


def _routing_config(
    *,
    promoted_field: str = "source_pulp_href",
    pulp_ref_field: str = "pulpResultsOciManifest",
) -> push_artifacts_to_storage.RunConfig:
    """Minimal RunConfig for uses_update_build unit tests."""
    return push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=False,
        oci_storage="",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field=pulp_ref_field,
        promoted_field=promoted_field,
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )


@pytest.mark.parametrize(
    ("manifest", "expected"),
    [
        ("packages.redhat.com/ns/oci/b@sha256:aaa", True),
        ("https://packages.redhat.com/api/pulp-content/ns/x", True),
        ("quay.io/build@sha256:bbb", False),
        ("", False),
    ],
)
def test_uses_update_build_by_artifact_host(manifest: str, expected: bool) -> None:
    """Route by pulp_results host: release registry vs build (quay)."""
    component = {"name": "c", "pulpResultsOciManifest": manifest}
    assert (
        push_artifacts_to_storage.uses_update_build(component, _routing_config()) is expected
    )


def test_uses_update_build_quay_wins_over_promoted_marker() -> None:
    """Build-namespace quay refs use transfer even when source_pulp_href is set."""
    component = {
        "pulpResultsOciManifest": "quay.io/build@sha256:abc",
        "source_pulp_href": "/pulp/api/v3/content/rpm/…/",
    }
    assert push_artifacts_to_storage.uses_update_build(component, _routing_config()) is False


def test_uses_update_build_promoted_field_fallback() -> None:
    """Without an OCI manifest, promoted marker still selects update-build."""
    component = {"customPromoted": "/pulp/href", "name": "c"}
    cfg = _routing_config(
        promoted_field="customPromoted", pulp_ref_field="pulpResultsOciManifest"
    )
    assert push_artifacts_to_storage.uses_update_build(component, cfg) is True


@patch(f"{TASK}.run_cmd")
def test_mixed_transfer_and_update_build(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Snapshot may contain both transfer and promoted update-build components."""
    snapshot = _make_snapshot(
        [
            {
                "name": "fresh",
                "pulpResultsOciManifest": "quay.io/new@sha256:111",
            },
            {
                "name": "promoted",
                "pulpResultsOciManifest": ("packages.redhat.com/ns/oci/old@sha256:222"),
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=_make_config(tmp_path),
    )

    assert mock_run_cmd.call_count == 2
    cmds = [c.args[0] for c in mock_run_cmd.call_args_list]
    assert sum(1 for cmd in cmds if "transfer" in cmd) == 1
    assert sum(1 for cmd in cmds if "update-build" in cmd) == 1


@patch(f"{TASK}.run_cmd")
def test_update_build_uses_param_pulp_results_json_override(
    mock_run_cmd: MagicMock,
    tmp_path: Path,
) -> None:
    """PARAM_PULP_RESULTS_JSON overrides component pulpResultsOciManifest."""
    snapshot = _make_snapshot(
        [
            {
                "name": "app",
                "pulpResultsOciManifest": ("packages.redhat.com/ns/oci/c@sha256:111"),
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    config = _make_config(tmp_path)
    config = push_artifacts_to_storage.RunConfig(
        **{
            **config.__dict__,
            "pulp_results_json": "packages.redhat.com/ns/oci/override@sha256:999",
        }
    )
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=config,
    )

    cmd = mock_run_cmd.call_args.args[0]
    assert "packages.redhat.com/ns/oci/override@sha256:999" in cmd
    assert "packages.redhat.com/ns/oci/c@sha256:111" not in cmd


@patch(f"{TASK}.run_cmd")
def test_koji_import_draft_true_runs_push(mock_run_cmd: MagicMock, tmp_path: Path) -> None:
    """Explicit koji_import_draft true proceeds to pulp-tool."""
    snapshot = _make_snapshot(
        [{"name": "app", "pulpResultsOciManifest": "quay.io/x@sha256:y"}]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=_make_config(tmp_path),
    )

    mock_run_cmd.assert_called_once()


def test_should_skip_storage_false_when_draft_true(tmp_path: Path) -> None:
    """should_skip_storage is false when cli.toml exists and draft import is enabled."""
    rok = tmp_path / "rok"
    rok.mkdir()
    (rok / "cli.toml").write_text("[x]", encoding="utf-8")
    data = {"pushOptions": {"koji_import_draft": True}}
    assert push_artifacts_to_storage.should_skip_storage(data, rok) is False


def test_run_invalid_snapshot_components_type(tmp_path: Path) -> None:
    """run() rejects snapshot JSON when components is not an array."""
    data_dir = tmp_path / "release"
    rok_access_path = tmp_path / "rok"
    rok_access_path.mkdir()
    (rok_access_path / "cli.toml").write_text("[x]", encoding="utf-8")
    _write_json(data_dir / "snapshot.json", {"components": "not-an-array"})
    _write_json(data_dir / "data.json", _make_data(True))

    with pytest.raises(TypeError, match="components"):
        push_artifacts_to_storage.run(
            data_dir=data_dir,
            snapshot_path="snapshot.json",
            data_path="data.json",
            snapshot_build_id="b",
            snapshot_namespace="n",
            rok_access_path=rok_access_path,
            config=_make_config(tmp_path),
        )


@patch(f"{TASK}.run_cmd")
@patch(f"{TASK}.retry_safety.RetrySafetyRecorder")
def test_retry_safety_wraps_update_build(
    mock_recorder_cls: MagicMock,
    mock_run_cmd: MagicMock,
    tmp_path: Path,
) -> None:
    """Unsafe operation markers fire around pulp-tool update-build."""
    recorder = MagicMock()
    mock_recorder_cls.from_env.return_value = recorder
    snapshot = _make_snapshot(
        [
            {
                "name": "app",
                "pulpResultsOciManifest": ("packages.redhat.com/ns/oci/x@sha256:y"),
            },
        ]
    )
    data = _make_data(True)
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path, snapshot=snapshot, data=data, create_cli_toml=True
    )
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-123",
        snapshot_namespace="test-ns",
        rok_access_path=rok_access_path,
        config=_make_config(tmp_path),
    )

    started = recorder.mark_unsafe_operation_started.call_args.kwargs.get("details") or {}
    assert started.get("component") == "app"
    recorder.mark_unsafe_operation_completed.assert_called()


def test_run_config_parses_custom_release_hosts(monkeypatch: pytest.MonkeyPatch) -> None:
    """PARAM_RELEASE_ARTIFACT_HOSTS overrides default release registry list."""
    monkeypatch.setenv("PARAM_RELEASE_ARTIFACT_HOSTS", "ArtiFact.EXAMPLE.com, other.test")
    cfg = push_artifacts_to_storage.run_config_from_env()
    assert cfg.release_artifact_hosts == ("artifact.example.com", "other.test")


@pytest.mark.parametrize(
    ("env_value", "expected_flag"),
    [
        ("false", False),
        ("maybe", True),
    ],
)
def test_run_config_env_flag_parsing(
    monkeypatch: pytest.MonkeyPatch,
    env_value: str,
    expected_flag: bool,
) -> None:
    """PARAM_USE_PULP_ORAS_CP_TARGET accepts falsey and generic truthy strings."""
    monkeypatch.setenv("PARAM_USE_PULP_ORAS_CP_TARGET", env_value)
    cfg = push_artifacts_to_storage.run_config_from_env()
    assert cfg.use_pulp_oras_cp_target is expected_flag


def test_uses_update_build_release_subdomain() -> None:
    """Subdomains of packages.redhat.com select update-build."""
    component = {"pulpResultsOciManifest": "registry.packages.redhat.com/ns@sha256:1"}
    assert push_artifacts_to_storage.uses_update_build(component, _routing_config()) is True


def test_uses_update_build_unknown_host_defaults_to_transfer(
    release_log_caplog: pytest.LogCaptureFixture,
) -> None:
    """Unknown registry hosts log a warning and use transfer."""
    component = {
        "name": "edge",
        "pulpResultsOciManifest": "unknown-registry.example/x@sha256:1",
    }
    with release_log_caplog.at_level(logging.WARNING, logger="release"):
        assert (
            push_artifacts_to_storage.uses_update_build(component, _routing_config()) is False
        )
    assert "unknown-registry.example" in release_log_caplog.text.lower()


def test_uses_update_build_parses_host_before_digest() -> None:
    """OCI refs with @sha256 before the first slash still resolve the registry host."""
    component = {"pulpResultsOciManifest": "my.registry.example@sha256:deadbeef/repo"}
    assert push_artifacts_to_storage.uses_update_build(component, _routing_config()) is False


def test_build_transfer_post_copy_internal_error() -> None:
    """Reject configs that set both pulp-oras-cp flag and oras-cp-target value."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="quay.io/conflict",
        use_pulp_oras_cp_target=True,
        oci_storage="",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    with pytest.raises(ValueError, match="internal error"):
        _transfer_argv(config=config, artifact_location="")


def test_build_transfer_uses_oci_storage_without_per_component_ref() -> None:
    """Build-id transfer may use PARAM_OCI_STORAGE as --oras-cp-target."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=False,
        oci_storage="quay.io/only-oci",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    cmd = _transfer_argv(config=config, artifact_location="")
    idx = cmd.index("--oras-cp-target")
    assert cmd[idx + 1] == "quay.io/only-oci"


def test_build_transfer_requires_oci_storage_for_component_oci_ref() -> None:
    """Per-component OCI refs require ociStorage or oras-cp-target."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=False,
        oci_storage="",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    with pytest.raises(ValueError, match="PARAM_OCI_STORAGE"):
        _transfer_argv(config=config, artifact_location="quay.io/x@sha256:1")


def test_build_transfer_requires_post_copy_configuration() -> None:
    """Transfer fails when no post-copy mode is configured."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="",
        use_pulp_oras_cp_target=False,
        oci_storage="",
        side_tag="",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    with pytest.raises(ValueError, match="PARAM_USE_PULP_ORAS_CP_TARGET"):
        _transfer_argv(config=config, artifact_location="")


def test_build_transfer_side_tag_requires_oci_storage() -> None:
    """Side-tag without PARAM_OCI_STORAGE is rejected."""
    config = push_artifacts_to_storage.RunConfig(
        oras_cp_target="quay.io/t",
        use_pulp_oras_cp_target=False,
        oci_storage="",
        side_tag="my-tag",
        source_pulp_config=None,
        files_base_path=Path("/results"),
        component_pulp_ref_field="pulpResultsOciManifest",
        promoted_field="source_pulp_href",
        release_artifact_hosts=push_artifacts_to_storage.DEFAULT_RELEASE_ARTIFACT_HOSTS,
        build_artifact_hosts=push_artifacts_to_storage.DEFAULT_BUILD_ARTIFACT_HOSTS,
        artifact_results_url=None,
        artifact_results_digest=None,
        pulp_results_json="",
    )
    with pytest.raises(ValueError, match="PARAM_OCI_STORAGE"):
        _transfer_argv(config=config)


def test_run_invalid_component_object_type(tmp_path: Path) -> None:
    """run() rejects snapshot components that are not JSON objects."""
    data_dir = tmp_path / "release"
    rok_access_path = tmp_path / "rok"
    rok_access_path.mkdir()
    (rok_access_path / "cli.toml").write_text("[x]", encoding="utf-8")
    _write_json(data_dir / "snapshot.json", {"components": ["not-a-dict"]})
    _write_json(data_dir / "data.json", _make_data(True))

    with pytest.raises(TypeError, match="Each snapshot component"):
        push_artifacts_to_storage.run(
            data_dir=data_dir,
            snapshot_path="snapshot.json",
            data_path="data.json",
            snapshot_build_id="b",
            snapshot_namespace="n",
            rok_access_path=rok_access_path,
            config=_make_config(tmp_path),
        )


@patch(f"{TASK}.run_config_from_env")
@patch(f"{TASK}.run_cmd")
def test_run_loads_config_from_env_when_omitted(
    mock_run_cmd: MagicMock,
    mock_run_config: MagicMock,
    tmp_path: Path,
) -> None:
    """run() calls run_config_from_env when config is not passed."""
    mock_run_config.return_value = _make_config(tmp_path)
    mock_run_cmd.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
    data_dir, rok_access_path, _ = _setup_files(
        tmp_path,
        snapshot=_make_snapshot(
            [{"name": "app", "pulpResultsOciManifest": "quay.io/x@sha256:y"}]
        ),
        data=_make_data(True),
        create_cli_toml=True,
    )

    push_artifacts_to_storage.run(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="b",
        snapshot_namespace="n",
        rok_access_path=rok_access_path,
    )

    mock_run_config.assert_called_once()


def test_main_reads_tekton_env_and_calls_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """main() wires Tekton PARAM_* env vars into run()."""
    data_dir = tmp_path / "release"
    monkeypatch.setenv("PARAM_DATA_DIR", str(data_dir))
    monkeypatch.setenv("PARAM_SNAPSHOT_PATH", "snapshot.json")
    monkeypatch.setenv("PARAM_DATA_PATH", "data.json")
    monkeypatch.setenv("PARAM_SNAPSHOT_BUILD_ID", "build-1")
    monkeypatch.setenv("PARAM_SNAPSHOT_NAMESPACE", "ns-1")

    with patch(f"{TASK}.run") as mock_run:
        assert push_artifacts_to_storage.main() == 0

    mock_run.assert_called_once_with(
        data_dir=data_dir,
        snapshot_path="snapshot.json",
        data_path="data.json",
        snapshot_build_id="build-1",
        snapshot_namespace="ns-1",
        rok_access_path=push_artifacts_to_storage.ROK_ACCESS_PATH,
    )


def test_package_main_entrypoint() -> None:
    """Module ``__main__`` entrypoint exits with main()'s return code."""
    module = "release_service_utils.tasks.managed.push_artifacts_to_storage.__main__"
    with (
        patch(f"{TASK}.main", return_value=0) as mock_main,
        pytest.raises(SystemExit) as exc,
    ):
        runpy.run_module(module, run_name="__main__")
    assert exc.value.code == 0
    mock_main.assert_called_once_with()
