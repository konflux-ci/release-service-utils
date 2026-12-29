"""Tests for ``push_snapshot``."""

from __future__ import annotations

import json
import subprocess
import threading
import time
import types
from collections.abc import Generator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, call, patch

import pytest

from release_service_utils.tasks.managed.push_snapshot import push_snapshot

TASK = "release_service_utils.tasks.managed.push_snapshot.push_snapshot"


def _write_json(path: Path, data: dict | list) -> None:
    path.write_text(json.dumps(data), encoding="utf-8")


def _default_snapshot(components: list[dict] | None = None) -> dict:
    return {
        "componentGroup": "test-group",
        "components": components
        or [
            {
                "name": "comp1",
                "version": "stable",
                "containerImage": "registry.io/image1@sha256:abc123",
                "repositories": [{"url": "prod.io/loc1", "tags": ["v1.0", "latest"]}],
                "pushSourceContainer": False,
            },
            {
                "name": "comp1",
                "version": "nightly",
                "containerImage": "registry.io/image2@sha256:def456",
                "repositories": [{"url": "prod.io/loc2", "tags": ["v1.0", "latest"]}],
                "pushSourceContainer": False,
            },
        ],
    }


def _default_data() -> dict:
    return {"mapping": {"defaults": {"pushSourceContainer": True}}}


class TestCreateSourceAuthFile:
    """Test source auth file creation with key remapping."""

    def test_remaps_registry_to_repo(self, tmp_path: Path) -> None:
        """Remap the bare-registry auth key to the full repository path."""
        auth_json = '{"auths":{"registry.io":{"auth":"token123"}}}'
        with patch(f"{TASK}.oci_auth.auth_json", return_value=auth_json):
            with patch(f"{TASK}.file.make_tempfile_path") as mock_tmp:
                tmp_file = tmp_path / "auth.json"
                mock_tmp.return_value = tmp_file
                result = push_snapshot.create_source_auth_file(
                    "registry.io/org/repo@sha256:abc"
                )

        data = json.loads(result.read_text(encoding="utf-8"))
        assert "registry.io/org/repo" in data["auths"]
        assert "registry.io" not in data["auths"]

    def test_handles_empty_auth(self, tmp_path: Path) -> None:
        """Write an empty auths object when select-oci-auth returns none."""
        with patch(f"{TASK}.oci_auth.auth_json", return_value="{}"):
            with patch(f"{TASK}.file.make_tempfile_path") as mock_tmp:
                tmp_file = tmp_path / "auth.json"
                mock_tmp.return_value = tmp_file
                result = push_snapshot.create_source_auth_file("registry.io/repo@sha256:abc")

        data = json.loads(result.read_text(encoding="utf-8"))
        assert data == {"auths": {}}


class TestCreateDestAuthFile:
    """Test destination auth file creation."""

    def test_remaps_non_docker_registry(self, tmp_path: Path) -> None:
        """Remap a non-docker.io registry auth key to the full repo path."""
        auth_json = '{"auths":{"quay.io":{"auth":"tok"}}}'
        with patch(f"{TASK}.oci_auth.auth_json", return_value=auth_json):
            with patch(f"{TASK}.file.make_tempfile_path") as mock_tmp:
                tmp_file = tmp_path / "auth.json"
                mock_tmp.return_value = tmp_file
                result = push_snapshot.create_dest_auth_file("quay.io/org/repo")

        data = json.loads(result.read_text(encoding="utf-8"))
        assert "quay.io/org/repo" in data["auths"]
        assert "quay.io" not in data["auths"]

    def test_keeps_docker_io_as_is(self, tmp_path: Path) -> None:
        """Keep the docker.io auth key unchanged for docker.io destinations."""
        auth_json = '{"auths":{"https://index.docker.io/v1/":{"auth":"tok"}}}'
        with patch(f"{TASK}.oci_auth.auth_json", return_value=auth_json):
            with patch(f"{TASK}.file.make_tempfile_path") as mock_tmp:
                tmp_file = tmp_path / "auth.json"
                mock_tmp.return_value = tmp_file
                result = push_snapshot.create_dest_auth_file("docker.io/library/image")

        data = json.loads(result.read_text(encoding="utf-8"))
        assert "https://index.docker.io/v1/" in data["auths"]

    def test_leaves_auths_when_registry_key_missing(self, tmp_path: Path) -> None:
        """Keep auths unchanged when the registry hostname is not a key."""
        auth_json = '{"auths":{"other.io":{"auth":"tok"}}}'
        with patch(f"{TASK}.oci_auth.auth_json", return_value=auth_json):
            with patch(f"{TASK}.file.make_tempfile_path") as mock_tmp:
                tmp_file = tmp_path / "auth.json"
                mock_tmp.return_value = tmp_file
                result = push_snapshot.create_dest_auth_file("quay.io/org/repo")

        data = json.loads(result.read_text(encoding="utf-8"))
        assert data["auths"] == {"other.io": {"auth": "tok"}}


class TestCreateCombinedDockerConfig:
    """Test merging source and dest auth files."""

    def test_merges_two_auth_files(self, tmp_path: Path) -> None:
        """Merge source and destination auth entries into one config."""
        src = tmp_path / "src.json"
        dst = tmp_path / "dst.json"
        src.write_text('{"auths":{"src-repo":{"auth":"a"}}}', encoding="utf-8")
        dst.write_text('{"auths":{"dst-repo":{"auth":"b"}}}', encoding="utf-8")
        config_dir = push_snapshot.create_combined_docker_config(src, dst)
        config = json.loads((config_dir / "config.json").read_text(encoding="utf-8"))
        assert "src-repo" in config["auths"]
        assert "dst-repo" in config["auths"]
        # cleanup
        (config_dir / "config.json").unlink()
        config_dir.rmdir()


class TestGetImageArchitectures:
    """Test get-image-architectures parsing."""

    def test_parses_jsonl_output(self) -> None:
        """Parse each JSON line into a platform entry."""
        output = (
            '{"platform":{"architecture":"amd64","os":"linux"}}\n'
            '{"platform":{"architecture":"arm64","os":"linux"}}\n'
        )
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                [], 0, stdout=output, stderr=""
            )
            entries = push_snapshot.get_image_architectures("reg.io/img:tag")
        assert len(entries) == 2
        assert entries[0]["platform"]["architecture"] == "amd64"
        assert entries[1]["platform"]["architecture"] == "arm64"

    def test_handles_empty_output(self) -> None:
        """Return an empty list when there is no architecture output."""
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
            entries = push_snapshot.get_image_architectures("reg.io/img:tag")
        assert entries == []

    def test_skips_blank_lines(self) -> None:
        """Ignore empty lines in the JSONL architecture output."""
        output = (
            '{"platform":{"architecture":"amd64","os":"linux"}}\n'
            "\n"
            "   \n"
            '{"platform":{"architecture":"arm64","os":"linux"}}\n'
        )
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                [], 0, stdout=output, stderr=""
            )
            entries = push_snapshot.get_image_architectures("reg.io/img:tag")
        assert len(entries) == 2
        assert entries[0]["platform"]["architecture"] == "amd64"
        assert entries[1]["platform"]["architecture"] == "arm64"


class TestOrasDiscoverReferrers:
    """Test oras discover wrapper."""

    def test_returns_referrers_on_success(self, tmp_path: Path) -> None:
        """Return parsed referrers when oras discover succeeds."""
        auth_file = tmp_path / "auth.json"
        auth_file.write_text("{}", encoding="utf-8")
        discover_output = json.dumps({"referrers": [{"digest": "sha256:ref1"}]})
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                [], 0, stdout=discover_output, stderr=""
            )
            referrers = push_snapshot.oras_discover_referrers(
                "reg.io/img@sha256:abc", auth_file
            )
        assert len(referrers) == 1

    def test_returns_manifests_key_on_success(self, tmp_path: Path) -> None:
        """Return referrers when oras reports them under the ``manifests`` key.

        ``oras discover --format json`` emits an OCI image index whose referrer
        descriptors live under ``manifests``; the wrapper must read that key,
        not only the legacy ``referrers`` key.
        """
        auth_file = tmp_path / "auth.json"
        auth_file.write_text("{}", encoding="utf-8")
        discover_output = json.dumps({"manifests": [{"digest": "sha256:ref1"}]})
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                [], 0, stdout=discover_output, stderr=""
            )
            referrers = push_snapshot.oras_discover_referrers(
                "reg.io/img@sha256:abc", auth_file
            )
        assert referrers == [{"digest": "sha256:ref1"}]

    def test_returns_empty_list_when_no_referrers(self, tmp_path: Path) -> None:
        """Return an empty list when neither key is present."""
        auth_file = tmp_path / "auth.json"
        auth_file.write_text("{}", encoding="utf-8")
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                [], 0, stdout=json.dumps({}), stderr=""
            )
            referrers = push_snapshot.oras_discover_referrers(
                "reg.io/img@sha256:abc", auth_file
            )
        assert referrers == []

    def test_raises_on_failure(self, tmp_path: Path) -> None:
        """Raise ``RuntimeError`` when oras discover exits non-zero."""
        auth_file = tmp_path / "auth.json"
        auth_file.write_text("{}", encoding="utf-8")
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                [], 1, stdout="", stderr="error"
            )
            with pytest.raises(RuntimeError, match="oras discover failed"):
                push_snapshot.oras_discover_referrers("reg.io/img@sha256:abc", auth_file)


class TestCosignCopy:
    """Test cosign copy wrapper."""

    def test_calls_cosign_with_docker_config(self, tmp_path: Path) -> None:
        """Invoke cosign copy with DOCKER_CONFIG pointed at the combined config."""
        config_dir = tmp_path / "docker"
        config_dir.mkdir()
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
            push_snapshot.cosign_copy("src:tag", "dst:tag", config_dir)
        mock_run.assert_called_once()
        call_kwargs = mock_run.call_args
        assert call_kwargs.kwargs["env"]["DOCKER_CONFIG"] == str(config_dir)

    def test_calls_cosign_with_only_argument(self, tmp_path: Path) -> None:
        """Invoke cosign copy with correct command args and the only argument when provided."""
        config_dir = tmp_path / "docker"
        config_dir.mkdir()
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
            push_snapshot.cosign_copy("src:tag", "dst:tag", config_dir, only="att,sbom")

        mock_run.assert_called_once()
        cmd = mock_run.call_args[0][0]
        assert cmd == ["cosign", "copy", "-f", "--only", "att,sbom", "src:tag", "dst:tag"]

    def test_calls_cosign_without_only_argument(self, tmp_path: Path) -> None:
        """Invoke cosign copy with correct command args without only argument."""
        config_dir = tmp_path / "docker"
        config_dir.mkdir()
        with patch(f"{TASK}.subprocess_cmd.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
            push_snapshot.cosign_copy("src:tag", "dst:tag", config_dir)

        mock_run.assert_called_once()
        cmd = mock_run.call_args[0][0]
        assert cmd == ["cosign", "copy", "-f", "src:tag", "dst:tag"]


class TestDiscoverArtifactsWithRetry:
    """Test _discover_artifacts_with_retry."""

    def test_returns_artifacts_on_success(self, tmp_path: Path) -> None:
        """Return the list of discovered referrers on the first try."""
        auth_file = tmp_path / "auth.json"
        auth_file.write_text("{}", encoding="utf-8")
        with patch(
            f"{TASK}.oras_discover_referrers",
            return_value=[{"digest": "sha256:a"}, {"digest": "sha256:b"}],
        ):
            referrers = push_snapshot._discover_artifacts_with_retry(
                "reg.io/img@sha256:abc", auth_file, retries=2
            )
        assert referrers == [{"digest": "sha256:a"}, {"digest": "sha256:b"}]

    def test_returns_empty_list_on_persistent_failure(self, tmp_path: Path) -> None:
        """Fall back to empty list of discovered artifacts after repeated failures."""
        auth_file = tmp_path / "auth.json"
        auth_file.write_text("{}", encoding="utf-8")
        with patch(
            f"{TASK}.oras_discover_referrers",
            side_effect=RuntimeError("fail"),
        ):
            artifacts = push_snapshot._discover_artifacts_with_retry(
                "reg.io/img@sha256:abc", auth_file, retries=1
            )
        assert artifacts == []


class TestRunJob:
    """Test _run_job error reporting."""

    @staticmethod
    def _lock_for_digest(_digest: str) -> threading.Lock:
        return threading.Lock()

    @staticmethod
    def _make_job() -> push_snapshot.PushJob:
        return push_snapshot.PushJob(
            origin_digest="sha256:abc",
            name="comp1",
            version="stable",
            container_image="reg.io/img@sha256:abc",
            repository_url="prod.io/loc",
            tag="v1",
            platform="",
            source_auth_file=Path("/tmp/auth.json"),
            retries=0,
            copy_bundle_migrations=False,
        )

    def test_reports_called_process_error_stderr_and_stdout(self) -> None:
        """Include subprocess stdout and stderr, not just the exit-status message.

        Stdout can carry progress output printed before a mid-upload failure,
        so it must not be dropped in favor of just the final stderr error.
        """
        exc = subprocess.CalledProcessError(
            1,
            ["cosign", "copy"],
            output="uploading layer 3/8\n",
            stderr="denied: permission denied\n",
        )

        def fake_push(_job: push_snapshot.PushJob) -> dict[str, str]:
            raise exc

        result, error = push_snapshot._run_job(
            fake_push, self._make_job(), self._lock_for_digest
        )

        assert result is None
        assert error is not None
        assert "uploading layer 3/8" in error
        assert "denied: permission denied" in error

    def test_reports_plain_exception_message(self) -> None:
        """Fall back to str(exc) for exceptions without captured stdout/stderr."""

        def fake_push(_job: push_snapshot.PushJob) -> dict[str, str]:
            raise RuntimeError("boom")

        result, error = push_snapshot._run_job(
            fake_push, self._make_job(), self._lock_for_digest
        )

        assert result is None
        assert error == "boom"


class TestPushImage:
    """Test push_image function."""

    def test_skips_when_digests_match(self, tmp_path: Path) -> None:
        """Skip pushing when the destination digest already matches."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text("{}", encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text("{}", encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(
                f"{TASK}.oras_utils.oras_resolve",
                return_value="sha256:abc123",
            ):
                result = push_snapshot.push_image(
                    push_snapshot.PushJob(
                        origin_digest="sha256:abc123",
                        name="comp1",
                        version="stable",
                        container_image="reg.io/img@sha256:abc123",
                        repository_url="prod.io/repo",
                        tag="v1.0",
                        platform="",
                        source_auth_file=source_auth,
                        retries=0,
                        copy_bundle_migrations=False,
                    )
                )

        assert result == {
            "name": "comp1",
            "version": "stable",
            "url": "prod.io/repo:v1.0",
        }

    # Backward compatibility: can be removed once every component has a version.
    def test_result_has_none_version_for_old_component(self, tmp_path: Path) -> None:
        """An old component with no version returns ``version`` None in its result."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text("{}", encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text("{}", encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(
                f"{TASK}.oras_utils.oras_resolve",
                return_value="sha256:abc123",
            ):
                result = push_snapshot.push_image(
                    push_snapshot.PushJob(
                        origin_digest="sha256:abc123",
                        name="comp1",
                        version=None,
                        container_image="reg.io/img@sha256:abc123",
                        repository_url="prod.io/repo",
                        tag="v1.0",
                        platform="",
                        source_auth_file=source_auth,
                        retries=0,
                        copy_bundle_migrations=False,
                    )
                )

        assert result == {
            "name": "comp1",
            "version": None,
            "url": "prod.io/repo:v1.0",
        }

    def test_performs_cosign_copy(self, tmp_path: Path) -> None:
        """Fall back to cosign copy when bundle migration copying is disabled."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value=None):
                with patch(f"{TASK}.create_combined_docker_config") as mock_config:
                    config_dir = tmp_path / "docker"
                    config_dir.mkdir()
                    (config_dir / "config.json").write_text("{}")
                    mock_config.return_value = config_dir

                    with patch(f"{TASK}.skopeo.copy") as mock_skopeo:
                        with patch(f"{TASK}.cosign_copy") as mock_cosign:
                            result = push_snapshot.push_image(
                                push_snapshot.PushJob(
                                    origin_digest="sha256:abc123",
                                    name="comp1",
                                    version="stable",
                                    container_image="reg.io/img@sha256:abc123",
                                    repository_url="prod.io/repo",
                                    tag="v1.0",
                                    platform="",
                                    source_auth_file=source_auth,
                                    retries=0,
                                    copy_bundle_migrations=False,
                                )
                            )

        mock_skopeo.assert_called_once_with(
            "docker://reg.io/img@sha256:abc123",
            "docker://prod.io/repo:v1.0",
            source_auth_file=source_auth,
            dest_auth_file=dest_file,
            all=True,
            check=True,
        )
        mock_cosign.assert_called_once_with(
            "reg.io/img@sha256:abc123", "prod.io/repo:v1.0", config_dir, only="att,sbom"
        )
        assert result == {
            "name": "comp1",
            "version": "stable",
            "url": "prod.io/repo:v1.0",
        }

    def test_does_not_mark_unsafe_before_local_setup_completes(self, tmp_path: Path) -> None:
        """Do not mark retry safety unsafe when local auth setup fails."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")
        retry_safety_recorder = MagicMock()

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value=None):
                with patch(
                    f"{TASK}.create_combined_docker_config",
                    side_effect=RuntimeError("docker config failed"),
                ):
                    with pytest.raises(RuntimeError, match="docker config failed"):
                        push_snapshot.push_image(
                            push_snapshot.PushJob(
                                origin_digest="sha256:abc123",
                                name="comp1",
                                version="stable",
                                container_image="reg.io/img@sha256:abc123",
                                repository_url="prod.io/repo",
                                tag="v1.0",
                                platform="",
                                source_auth_file=source_auth,
                                retries=0,
                                copy_bundle_migrations=False,
                                retry_safety_recorder=retry_safety_recorder,
                            )
                        )

        retry_safety_recorder.mark_unsafe_operation_started.assert_not_called()
        retry_safety_recorder.mark_unsafe_operation_completed.assert_not_called()

    def test_uses_oras_cp_with_artifacts(self, tmp_path: Path) -> None:
        """Use oras cp when attached artifacts are discovered."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value=None):
                with patch(f"{TASK}.create_combined_docker_config") as mock_config:
                    config_dir = tmp_path / "docker"
                    config_dir.mkdir()
                    (config_dir / "config.json").write_text("{}")
                    mock_config.return_value = config_dir

                    with patch(
                        f"{TASK}._discover_artifacts_with_retry",
                        return_value=[
                            {
                                "digest": "sha256:art1",
                                "artifactType": "application/vnd.example.sbom",
                            }
                        ],
                    ):
                        with patch(f"{TASK}.oras_utils.oras_cp") as mock_oras:
                            result = push_snapshot.push_image(
                                push_snapshot.PushJob(
                                    origin_digest="sha256:abc",
                                    name="comp1",
                                    version="stable",
                                    container_image="reg.io/img@sha256:abc",
                                    repository_url="prod.io/repo",
                                    tag="v1.0",
                                    platform="linux/amd64",
                                    source_auth_file=source_auth,
                                    retries=0,
                                    copy_bundle_migrations=True,
                                )
                            )

        mock_oras.assert_has_calls(
            [
                call(
                    "reg.io/img@sha256:abc",
                    "prod.io/repo:v1.0",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
                call(
                    "reg.io/img@sha256:art1",
                    "prod.io/repo@sha256:art1",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
            ]
        )
        assert mock_oras.call_count == 2
        assert result["url"] == "prod.io/repo:v1.0"

    def test_skips_cosign_signatures_when_copying_artifacts(self, tmp_path: Path) -> None:
        """Skip cosign signatures when copying attached artifacts.

        Also skip artifacts with no digest attribute.
        """
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value=None):
                with patch(f"{TASK}.create_combined_docker_config") as mock_config:
                    config_dir = tmp_path / "docker"
                    config_dir.mkdir()
                    (config_dir / "config.json").write_text("{}")
                    mock_config.return_value = config_dir

                    with patch(
                        f"{TASK}._discover_artifacts_with_retry",
                        return_value=[
                            {
                                "digest": "sha256:sig1",
                                "artifactType": "application/vnd.dev.cosign.signature.v1+json",
                            },
                            {
                                "digest": "sha256:art1",
                                "artifactType": "application/vnd.example.sbom",
                            },
                            {
                                "digest": None,
                                "artifactType": "application/vnd.example.sbom",
                            },
                        ],
                    ):
                        with patch(f"{TASK}.oras_utils.oras_cp") as mock_oras:
                            result = push_snapshot.push_image(
                                push_snapshot.PushJob(
                                    origin_digest="sha256:abc",
                                    name="comp1",
                                    version="stable",
                                    container_image="reg.io/img@sha256:abc",
                                    repository_url="prod.io/repo",
                                    tag="v1.0",
                                    platform="linux/amd64",
                                    source_auth_file=source_auth,
                                    retries=0,
                                    copy_bundle_migrations=True,
                                )
                            )

        mock_oras.assert_has_calls(
            [
                call(
                    "reg.io/img@sha256:abc",
                    "prod.io/repo:v1.0",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
                call(
                    "reg.io/img@sha256:art1",
                    "prod.io/repo@sha256:art1",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
            ]
        )
        assert mock_oras.call_count == 2
        assert result["url"] == "prod.io/repo:v1.0"

    def test_copies_multiple_artifacts_to_digest_reference(self, tmp_path: Path) -> None:
        """Copy multiple artifacts to the digest reference to prevent overwrites.

        When multiple artifacts exist, they should be copied to the pushed image's
        digest reference rather than the tag reference. This prevents each artifact
        from overwriting the previous one at the tag.
        """
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            resolve_calls = [0]

            def resolve_side_effect(ref, **kwargs):
                resolve_calls[0] += 1
                if resolve_calls[0] == 1:
                    return None
                return "sha256:pushed123"

            with patch(f"{TASK}.oras_utils.oras_resolve", side_effect=resolve_side_effect):
                with patch(f"{TASK}.create_combined_docker_config") as mock_config:
                    config_dir = tmp_path / "docker"
                    config_dir.mkdir()
                    (config_dir / "config.json").write_text("{}")
                    mock_config.return_value = config_dir

                    with patch(
                        f"{TASK}._discover_artifacts_with_retry",
                        return_value=[
                            {
                                "digest": "sha256:art1",
                                "artifactType": "application/sarif+json",
                            },
                            {
                                "digest": "sha256:art2",
                                "artifactType": "application/sarif+json",
                            },
                        ],
                    ):
                        with patch(f"{TASK}.oras_utils.oras_cp") as mock_oras:
                            result = push_snapshot.push_image(
                                push_snapshot.PushJob(
                                    origin_digest="sha256:abc",
                                    name="comp1",
                                    version="stable",
                                    container_image="reg.io/img@sha256:abc",
                                    repository_url="prod.io/repo",
                                    tag="v1.0",
                                    platform="",
                                    source_auth_file=source_auth,
                                    retries=0,
                                    copy_bundle_migrations=True,
                                )
                            )

        mock_oras.assert_has_calls(
            [
                call(
                    "reg.io/img@sha256:abc",
                    "prod.io/repo:v1.0",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
                call(
                    "reg.io/img@sha256:art1",
                    "prod.io/repo@sha256:art1",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
                call(
                    "reg.io/img@sha256:art2",
                    "prod.io/repo@sha256:art2",
                    from_auth=source_auth,
                    to_auth=dest_file,
                    recursive=False,
                ),
            ]
        )
        assert mock_oras.call_count == 3
        assert result["url"] == "prod.io/repo:v1.0"

    def test_walks_per_arch_digests_for_artifacts(self, tmp_path: Path) -> None:
        """Discover attached artifacts on each per-arch digest, not just the index.

        Per-architecture scan reports (e.g. roxctl) are attached to the
        per-arch manifests rather than the top-level image index, so discovery
        must walk ``arch_digests``. Artifacts seen on more than one reference
        are copied only once.
        """
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        discover_by_ref = {
            "reg.io/img@sha256:index": [
                {"digest": "sha256:shared", "artifactType": "application/vnd.example.sbom"},
            ],
            "reg.io/img@sha256:amd64": [
                {"digest": "sha256:shared", "artifactType": "application/vnd.example.sbom"},
                {"digest": "sha256:roxamd64", "artifactType": "application/sarif+json"},
            ],
            "reg.io/img@sha256:arm64": [
                {"digest": "sha256:roxarm64", "artifactType": "application/sarif+json"},
            ],
        }

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value=None):
                with patch(f"{TASK}.create_combined_docker_config") as mock_config:
                    config_dir = tmp_path / "docker"
                    config_dir.mkdir()
                    (config_dir / "config.json").write_text("{}")
                    mock_config.return_value = config_dir

                    with patch(
                        f"{TASK}._discover_artifacts_with_retry",
                        side_effect=lambda ref, _auth, _retries: discover_by_ref.get(ref, []),
                    ):
                        with patch(f"{TASK}.oras_utils.oras_cp") as mock_oras:
                            result = push_snapshot.push_image(
                                push_snapshot.PushJob(
                                    origin_digest="sha256:index",
                                    name="comp1",
                                    version="stable",
                                    container_image="reg.io/img@sha256:index",
                                    repository_url="prod.io/repo",
                                    tag="v1.0",
                                    platform="linux/amd64",
                                    source_auth_file=source_auth,
                                    retries=0,
                                    copy_bundle_migrations=True,
                                    arch_digests=("sha256:amd64", "sha256:arm64"),
                                )
                            )

        copied_digests = [
            c.args[0].split("@", 1)[1]
            for c in mock_oras.call_args_list
            if "@" in c.args[0] and c.args[0] != "reg.io/img@sha256:index"
        ]
        # The shared artifact is copied once; each per-arch roxctl report once.
        assert sorted(copied_digests) == [
            "sha256:roxamd64",
            "sha256:roxarm64",
            "sha256:shared",
        ]
        assert result["url"] == "prod.io/repo:v1.0"

    def test_reconciles_artifacts_when_image_already_present(self, tmp_path: Path) -> None:
        """Backfill attachments when the image already exists at the destination.

        The image transfer is skipped (the destination already holds the
        origin digest), but attached artifacts are still discovered and copied
        so scan reports can be backfilled onto an image released before copying
        was enabled, or completed after a prior partial failure.
        """
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            # Destination already holds the origin digest.
            with patch(f"{TASK}.oras_utils.oras_resolve", return_value="sha256:abc"):
                with patch(f"{TASK}.create_combined_docker_config") as mock_config:
                    config_dir = tmp_path / "docker"
                    config_dir.mkdir()
                    (config_dir / "config.json").write_text("{}")
                    mock_config.return_value = config_dir

                    with patch(
                        f"{TASK}._discover_artifacts_with_retry",
                        return_value=[
                            {
                                "digest": "sha256:art1",
                                "artifactType": "application/sarif+json",
                            }
                        ],
                    ):
                        with patch(f"{TASK}.skopeo.copy") as mock_skopeo:
                            with patch(f"{TASK}.oras_utils.oras_cp") as mock_oras:
                                result = push_snapshot.push_image(
                                    push_snapshot.PushJob(
                                        origin_digest="sha256:abc",
                                        name="comp1",
                                        version="stable",
                                        container_image="reg.io/img@sha256:abc",
                                        repository_url="prod.io/repo",
                                        tag="v1.0",
                                        platform="linux/amd64",
                                        source_auth_file=source_auth,
                                        retries=0,
                                        copy_bundle_migrations=True,
                                        arch_digests=("sha256:amd64",),
                                    )
                                )

        # Image transfer is skipped: no skopeo copy, and no image-ref oras cp;
        # only the attachment is copied.
        mock_skopeo.assert_not_called()
        mock_oras.assert_called_once_with(
            "reg.io/img@sha256:art1",
            "prod.io/repo@sha256:art1",
            from_auth=source_auth,
            to_auth=dest_file,
            recursive=False,
        )
        assert result == {
            "name": "comp1",
            "version": "stable",
            "url": "prod.io/repo:v1.0",
        }

    def test_skips_entirely_when_present_and_copying_disabled(self, tmp_path: Path) -> None:
        """Skip discovery and copy when the image is present and copying is off."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value="sha256:abc"):
                with patch(f"{TASK}._discover_artifacts_with_retry") as mock_discover:
                    with patch(f"{TASK}.skopeo.copy") as mock_skopeo:
                        with patch(f"{TASK}.oras_utils.oras_cp") as mock_oras:
                            result = push_snapshot.push_image(
                                push_snapshot.PushJob(
                                    origin_digest="sha256:abc",
                                    name="comp1",
                                    version="stable",
                                    container_image="reg.io/img@sha256:abc",
                                    repository_url="prod.io/repo",
                                    tag="v1.0",
                                    platform="",
                                    source_auth_file=source_auth,
                                    retries=0,
                                    copy_bundle_migrations=False,
                                )
                            )

        mock_discover.assert_not_called()
        mock_skopeo.assert_not_called()
        mock_oras.assert_not_called()
        assert result == {
            "name": "comp1",
            "version": "stable",
            "url": "prod.io/repo:v1.0",
        }

    def test_retries_on_failure(self, tmp_path: Path) -> None:
        """Retry a failed copy and succeed on the next attempt."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with (
            patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth,
            patch(f"{TASK}.oras_utils.oras_resolve", return_value=None),
            patch(f"{TASK}.skopeo.copy", return_value=None),
            patch(f"{TASK}.create_combined_docker_config") as mock_config,
            patch(f"{TASK}.cosign_copy", side_effect=[RuntimeError("timeout"), None]),
        ):
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            config_dir = tmp_path / "docker"
            config_dir.mkdir()
            (config_dir / "config.json").write_text("{}")
            mock_config.return_value = config_dir

            result = push_snapshot.push_image(
                push_snapshot.PushJob(
                    origin_digest="sha256:abc",
                    name="comp1",
                    version="stable",
                    container_image="reg.io/img@sha256:abc",
                    repository_url="prod.io/repo",
                    tag="v1.0",
                    platform="",
                    source_auth_file=source_auth,
                    retries=1,
                    copy_bundle_migrations=False,
                )
            )

        assert result["url"] == "prod.io/repo:v1.0"

    def test_raises_after_max_retries(self, tmp_path: Path) -> None:
        """Raise once the retry budget is exhausted."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text('{"auths":{}}', encoding="utf-8")

        with (
            patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth,
            patch(f"{TASK}.oras_utils.oras_resolve", return_value=None),
            patch(f"{TASK}.skopeo.copy", return_value=None),
            patch(f"{TASK}.create_combined_docker_config") as mock_config,
            patch(
                f"{TASK}.cosign_copy",
                side_effect=RuntimeError("persistent failure"),
            ),
        ):

            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text('{"auths":{}}', encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            config_dir = tmp_path / "docker"
            config_dir.mkdir()
            (config_dir / "config.json").write_text("{}")
            mock_config.return_value = config_dir

            with pytest.raises(RuntimeError, match="persistent"):
                push_snapshot.push_image(
                    push_snapshot.PushJob(
                        origin_digest="sha256:abc",
                        name="comp1",
                        version="stable",
                        container_image="reg.io/img@sha256:abc",
                        repository_url="prod.io/repo",
                        tag="v1.0",
                        platform="",
                        source_auth_file=source_auth,
                        retries=1,
                        copy_bundle_migrations=False,
                    )
                )


class TestPushMigrationArtifact:
    """Test push_migration_artifact function."""

    def test_skips_when_already_exists(self, tmp_path: Path) -> None:
        """Skip copying when the migration artifact already exists at destination."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text("{}", encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text("{}", encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(
                f"{TASK}.oras_utils.oras_resolve",
                return_value="sha256:mig123",
            ):
                with patch(f"{TASK}.oras_utils.oras_cp") as mock_cp:
                    push_snapshot.push_migration_artifact(
                        push_snapshot.MigrationJob(
                            source_repo="reg.io/repo",
                            migration_digest="sha256:mig123",
                            name="comp1",
                            version="stable",
                            repository_url="prod.io/dest",
                            migration_tag="migration-v1",
                            source_auth_file=source_auth,
                            retries=0,
                        )
                    )

        mock_cp.assert_not_called()

    def test_copies_migration_artifact(self, tmp_path: Path) -> None:
        """Copy the migration artifact when it is missing at destination."""
        source_auth = tmp_path / "src_auth.json"
        source_auth.write_text("{}", encoding="utf-8")

        with patch(f"{TASK}.create_dest_auth_file") as mock_dest_auth:
            dest_file = tmp_path / "dest_auth.json"
            dest_file.write_text("{}", encoding="utf-8")
            mock_dest_auth.return_value = dest_file

            with patch(f"{TASK}.oras_utils.oras_resolve", return_value=None):
                with patch(f"{TASK}.oras_utils.oras_cp") as mock_cp:
                    push_snapshot.push_migration_artifact(
                        push_snapshot.MigrationJob(
                            source_repo="reg.io/repo",
                            migration_digest="sha256:mig123",
                            name="comp1",
                            version="stable",
                            repository_url="prod.io/dest",
                            migration_tag="migration-v1",
                            source_auth_file=source_auth,
                            retries=0,
                        )
                    )

        mock_cp.assert_called_once()
        call_args = mock_cp.call_args
        assert call_args[0][0] == "reg.io/repo@sha256:mig123"
        assert call_args[0][1] == "prod.io/dest:migration-v1"


class TestValidateSnapshot:
    """Test snapshot validation."""

    def test_passes_with_valid_tags(self) -> None:
        """Accept a snapshot where every repository has tags."""
        snapshot = {
            "components": [
                {"repositories": [{"tags": ["v1.0"]}]},
            ]
        }
        push_snapshot.validate_snapshot(snapshot)

    def test_fails_on_missing_tags(self) -> None:
        """Raise ``RuntimeError`` when a repository has no tags key."""
        snapshot = {
            "components": [
                {"repositories": [{"url": "prod.io/repo"}]},
            ]
        }
        with pytest.raises(RuntimeError, match="do not contain tags"):
            push_snapshot.validate_snapshot(snapshot)

    def test_fails_on_empty_tags(self) -> None:
        """Raise ``RuntimeError`` when a repository's tags list is empty."""
        snapshot = {
            "components": [
                {"repositories": [{"tags": []}]},
            ]
        }
        with pytest.raises(RuntimeError, match="do not contain tags"):
            push_snapshot.validate_snapshot(snapshot)


@pytest.fixture
def run_mocks(tmp_path: Path) -> Generator[types.SimpleNamespace, None, None]:
    """Patch common external dependencies for ``run()`` tests.

    Tests can override any mock's ``return_value`` or ``side_effect``
    before calling ``run()``.
    """
    src_auth = tmp_path / "src_auth.json"
    src_auth.write_text("{}", encoding="utf-8")

    with (
        patch(
            f"{TASK}.create_source_auth_file",
            return_value=src_auth,
        ) as m_auth,
        patch(f"{TASK}.get_image_architectures") as m_arch,
        patch(f"{TASK}.skopeo.inspect") as m_inspect,
        patch(f"{TASK}.oras_utils.oras_resolve") as m_resolve,
        patch(f"{TASK}.push_image") as m_push,
        patch(f"{TASK}.push_migration_artifact") as m_mig,
    ):
        m_arch.return_value = [{"platform": {"architecture": "amd64", "os": "linux"}}]
        m_inspect.return_value = subprocess.CompletedProcess(
            [], 0, stdout='{"mediaType": "my_media_type"}', stderr=""
        )
        m_resolve.return_value = "sha256:origin123"
        m_push.side_effect = lambda job: {
            "name": job.name,
            "version": job.version,
            "url": f"{job.repository_url}:{job.tag}",
        }
        yield types.SimpleNamespace(
            src_auth=src_auth,
            create_source_auth_file=m_auth,
            get_image_architectures=m_arch,
            inspect=m_inspect,
            resolve=m_resolve,
            push_image=m_push,
            push_migration_artifact=m_mig,
        )


class TestRun:
    """Test the run() orchestration."""

    def test_missing_snapshot_file(self, tmp_path: Path) -> None:
        """Raise ``RuntimeError`` when the snapshot file does not exist."""
        with pytest.raises(RuntimeError, match="No valid snapshot file"):
            push_snapshot.run(
                tmp_path / "missing.json",
                tmp_path / "data.json",
                tmp_path / "results",
                20,
                3,
                False,
            )

    def test_missing_data_file(self, tmp_path: Path) -> None:
        """Raise ``RuntimeError`` when the data file does not exist."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        with pytest.raises(RuntimeError, match="No data JSON"):
            push_snapshot.run(
                snapshot_file,
                tmp_path / "missing.json",
                tmp_path / "results",
                20,
                3,
                False,
            )

    def test_fails_on_tagless_component(self, tmp_path: Path) -> None:
        """Raise ``RuntimeError`` when a component's repository has no tags."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            {
                "components": [
                    {
                        "name": "comp1",
                        "version": "stable",
                        "containerImage": "reg.io/img@sha256:abc",
                        "repositories": [{"url": "prod.io/loc"}],
                    }
                ]
            },
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())

        with pytest.raises(RuntimeError, match="do not contain tags"):
            push_snapshot.run(
                snapshot_file,
                data_file,
                tmp_path / "results",
                20,
                3,
                False,
            )

    def test_basic_push_flow(self, tmp_path: Path, run_mocks) -> None:
        """Push each tag of both versions and keep each version's name, shasum and URLs."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        run_mocks.resolve.side_effect = lambda ref, **kwargs: ref.split("@")[-1]

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        # Two versions, two tags each.
        assert run_mocks.push_image.call_count == 4
        results_file = results_dir / "push-snapshot-results.json"
        assert results_file.is_file()
        results = json.loads(results_file.read_text(encoding="utf-8"))
        by_version = {img["version"]: img for img in results["images"]}

        assert by_version["stable"]["name"] == "comp1"
        assert by_version["stable"]["shasum"] == "sha256:abc123"
        assert sorted(by_version["stable"]["urls"]) == [
            "prod.io/loc1:latest",
            "prod.io/loc1:v1.0",
        ]

        assert by_version["nightly"]["name"] == "comp1"
        assert by_version["nightly"]["shasum"] == "sha256:def456"
        assert sorted(by_version["nightly"]["urls"]) == [
            "prod.io/loc2:latest",
            "prod.io/loc2:v1.0",
        ]

    # Backward compatibility: can be removed once every component has a version.
    def test_basic_push_flow_without_version(self, tmp_path: Path, run_mocks) -> None:
        """Same as test_basic_push_flow for an old component with no version."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": "comp1",
                        "containerImage": "registry.io/image1@sha256:abc123",
                        "repositories": [{"url": "prod.io/loc1", "tags": ["v1.0", "latest"]}],
                        "pushSourceContainer": False,
                    }
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        run_mocks.resolve.side_effect = lambda ref, **kwargs: ref.split("@")[-1]

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        assert run_mocks.push_image.call_count == 2
        results = json.loads((results_dir / "push-snapshot-results.json").read_text())
        image = results["images"][0]
        assert image["name"] == "comp1"
        assert image["version"] is None
        assert image["shasum"] == "sha256:abc123"
        assert sorted(image["urls"]) == ["prod.io/loc1:latest", "prod.io/loc1:v1.0"]

    def test_source_container_push(self, tmp_path: Path, run_mocks) -> None:
        """Push the source container tag alongside the main and tag-source pushes."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": "comp1",
                        "version": "stable",
                        "containerImage": "reg.io/img@sha256:abc",
                        "repositories": [{"url": "prod.io/loc", "tags": ["v1"]}],
                        "pushSourceContainer": True,
                    }
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, {"mapping": {"defaults": {}}})
        results_dir = tmp_path / "results"

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        # 1 source tag push + 1 main tag + 1 tag-source = 3
        assert run_mocks.push_image.call_count == 3

    def test_source_container_not_found_raises(self, tmp_path: Path, run_mocks) -> None:
        """Raise ``RuntimeError`` when the source container digest can't be resolved."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": "comp1",
                        "version": "stable",
                        "containerImage": "reg.io/img@sha256:abc",
                        "repositories": [{"url": "prod.io/loc", "tags": ["v1"]}],
                        "pushSourceContainer": True,
                    }
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, {"mapping": {"defaults": {}}})

        resolve_calls = [0]

        def _resolve(ref, **kwargs):
            resolve_calls[0] += 1
            if resolve_calls[0] == 1:
                return "sha256:origin123"
            return None

        run_mocks.resolve.side_effect = _resolve

        with pytest.raises(RuntimeError, match="Source container.*not found"):
            push_snapshot.run(
                snapshot_file,
                data_file,
                tmp_path / "results",
                5,
                0,
                False,
            )

    def test_multi_arch_sets_platform(self, tmp_path: Path, run_mocks) -> None:
        """Set the job platform to the first architecture of a multi-arch image."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        run_mocks.get_image_architectures.return_value = [
            {"platform": {"architecture": "amd64", "os": "linux"}},
            {"platform": {"architecture": "arm64", "os": "linux"}},
        ]
        idx = "application/vnd.oci.image.index.v1+json"
        run_mocks.inspect.return_value = subprocess.CompletedProcess(
            [], 0, stdout=json.dumps({"mediaType": idx}), stderr=""
        )

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        for c in run_mocks.push_image.call_args_list:
            job = c[0][0]
            assert job.platform == "linux/amd64"

    def test_migration_artifacts(self, tmp_path: Path, run_mocks) -> None:
        """Push the migration artifact annotated on a component."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": "comp1",
                        "version": "stable",
                        "containerImage": "reg.io/img@sha256:abc",
                        "repositories": [{"url": "prod.io/loc", "tags": ["v1"]}],
                        "pushSourceContainer": False,
                        "metadata": {
                            "annotations": [
                                {
                                    "name": "dev.konflux-ci.task.migration.digest",
                                    "value": "sha256:migdigest",
                                },
                                {
                                    "name": "dev.konflux-ci.task.migration.tag",
                                    "value": "mig-tag-v1",
                                },
                            ]
                        },
                    }
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, True)

        run_mocks.push_migration_artifact.assert_called_once_with(
            push_snapshot.MigrationJob(
                source_repo="reg.io/img",
                migration_digest="sha256:migdigest",
                name="comp1",
                version="stable",
                repository_url="prod.io/loc",
                migration_tag="mig-tag-v1",
                source_auth_file=run_mocks.src_auth,
                retries=0,
            )
        )

    def test_migration_flag_without_annotations(self, tmp_path: Path, run_mocks) -> None:
        """Skip migration push when copy_bundle_migrations=True but no annotations."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, True)

        run_mocks.push_migration_artifact.assert_not_called()

    def test_skopeo_inspect_failure_raises(self, tmp_path: Path, run_mocks) -> None:
        """A failed skopeo inspect --raw should abort the run."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())

        run_mocks.inspect.return_value = subprocess.CompletedProcess(
            [], 1, stdout="", stderr="connection refused"
        )

        with pytest.raises(RuntimeError, match="skopeo inspect failed"):
            push_snapshot.run(snapshot_file, data_file, tmp_path / "results", 5, 0, False)

    def test_origin_digest_resolve_failure_raises(self, tmp_path: Path, run_mocks) -> None:
        """A failed oras resolve for the origin digest should abort the run."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())

        run_mocks.resolve.return_value = None

        with pytest.raises(RuntimeError, match="Failed to resolve digest"):
            push_snapshot.run(snapshot_file, data_file, tmp_path / "results", 5, 0, False)

    def test_push_failure_raises(self, tmp_path: Path, run_mocks) -> None:
        """Raise ``RuntimeError`` when a push job fails."""
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot())
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())

        run_mocks.push_image.side_effect = RuntimeError("push failed")

        with pytest.raises(RuntimeError, match="One or more jobs failed"):
            push_snapshot.run(snapshot_file, data_file, tmp_path / "results", 5, 0, False)

    def test_tags_within_component_run_sequentially(
        self, tmp_path: Path, run_mocks: types.SimpleNamespace
    ) -> None:
        """Tags of the same component must never push concurrently.

        Concurrent pushes of different tags for the same (not-yet-present)
        image would race to upload the same layers to the destination.
        """
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": "comp1",
                        "version": "stable",
                        "containerImage": "registry.io/image1@sha256:abc123",
                        "repositories": [{"url": "prod.io/loc1", "tags": ["v1", "v2", "v3"]}],
                        "pushSourceContainer": False,
                    }
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        active = 0
        max_active = 0
        lock = threading.Lock()

        def fake_push_image(job: push_snapshot.PushJob) -> dict[str, str]:
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            time.sleep(0.05)
            with lock:
                active -= 1
            return {
                "name": job.name,
                "version": job.version,
                "url": f"{job.repository_url}:{job.tag}",
            }

        run_mocks.push_image.side_effect = fake_push_image

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        assert max_active == 1
        assert run_mocks.push_image.call_count == 3

    def test_same_digest_across_components_runs_sequentially(
        self, tmp_path: Path, run_mocks: types.SimpleNamespace
    ) -> None:
        """Different components sharing an image digest must not race either.

        Two components can reference the exact same image; pushes for that
        digest must still serialize even though they belong to different
        components.
        """
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": f"comp{i}",
                        "version": "stable",
                        "containerImage": "registry.io/shared@sha256:shared123",
                        "repositories": [{"url": f"prod.io/loc{i}", "tags": ["v1"]}],
                        "pushSourceContainer": False,
                    }
                    for i in range(3)
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        active = 0
        max_active = 0
        lock = threading.Lock()

        def fake_push_image(job: push_snapshot.PushJob) -> dict[str, str]:
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            time.sleep(0.05)
            with lock:
                active -= 1
            return {
                "name": job.name,
                "version": job.version,
                "url": f"{job.repository_url}:{job.tag}",
            }

        run_mocks.push_image.side_effect = fake_push_image

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        assert max_active == 1
        assert run_mocks.push_image.call_count == 3

    def test_main_and_source_container_run_concurrently(
        self, tmp_path: Path, run_mocks: types.SimpleNamespace
    ) -> None:
        """Main image and source container pushes may run in parallel.

        They copy distinct content, so unlike same-content tag pushes they
        don't need to be serialized against each other.
        """
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(
            snapshot_file,
            _default_snapshot(
                [
                    {
                        "name": "comp1",
                        "version": "stable",
                        "containerImage": "registry.io/image1@sha256:abc123",
                        "repositories": [{"url": "prod.io/loc1", "tags": ["v1"]}],
                        "pushSourceContainer": True,
                    }
                ]
            ),
        )
        data_file = tmp_path / "data.json"
        _write_json(data_file, {"mapping": {"defaults": {}}})
        results_dir = tmp_path / "results"

        resolve_calls = [0]

        def _resolve(ref: str, **kwargs: Any) -> str:
            resolve_calls[0] += 1
            return "sha256:origin123" if resolve_calls[0] == 1 else "sha256:srccontainer456"

        run_mocks.resolve.side_effect = _resolve

        main_started = threading.Event()
        source_started = threading.Event()

        def fake_push_image(job: push_snapshot.PushJob) -> dict[str, str]:
            if job.origin_digest == "sha256:origin123":
                main_started.set()
                assert source_started.wait(
                    timeout=2
                ), "source container job never overlapped with main image job"
            else:
                source_started.set()
                assert main_started.wait(
                    timeout=2
                ), "main image job never overlapped with source container job"
            return {
                "name": job.name,
                "version": job.version,
                "url": f"{job.repository_url}:{job.tag}",
            }

        run_mocks.push_image.side_effect = fake_push_image

        push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        assert run_mocks.push_image.call_count == 3

    def test_burst_triggers_stabilization_delay(self, tmp_path: Path, run_mocks) -> None:
        """Every BURST_SIZE-th submitted job should sleep for stabilization."""
        components = [
            {
                "name": f"comp{i}",
                "version": "stable",
                "containerImage": f"registry.io/image{i}@sha256:abc123",
                "repositories": [{"url": "prod.io/loc1", "tags": ["v1.0"]}],
                "pushSourceContainer": False,
            }
            for i in range(push_snapshot.BURST_SIZE)
        ]
        snapshot_file = tmp_path / "snapshot.json"
        _write_json(snapshot_file, _default_snapshot(components))
        data_file = tmp_path / "data.json"
        _write_json(data_file, _default_data())
        results_dir = tmp_path / "results"

        with patch(f"{TASK}.time.sleep") as mock_sleep:
            push_snapshot.run(snapshot_file, data_file, results_dir, 5, 0, False)

        mock_sleep.assert_called_once_with(push_snapshot.STABILIZATION_DELAY)


class TestMain:
    """Test the CLI entry point."""

    def test_success(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        """Read environment variables and call run() with parsed arguments."""
        snapshot_file = tmp_path / "snapshot.json"
        data_file = tmp_path / "data.json"
        results_dir = tmp_path / "results"
        _write_json(snapshot_file, _default_snapshot())
        _write_json(data_file, _default_data())

        monkeypatch.setenv("SNAPSHOT_FILE", str(snapshot_file))
        monkeypatch.setenv("DATA_FILE", str(data_file))
        monkeypatch.setenv("RESULTS_DIR", str(results_dir))
        monkeypatch.setenv("CONCURRENT_LIMIT", "2")
        monkeypatch.setenv("RETRIES", "0")

        with patch(f"{TASK}.authentication.setup_ca_cert"):
            with patch(f"{TASK}.run") as mock_run:
                push_snapshot.main()

        mock_run.assert_called_once_with(snapshot_file, data_file, results_dir, 2, 0, False)

    def test_missing_snapshot_file_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Raise ``ValueError`` when SNAPSHOT_FILE is unset."""
        monkeypatch.delenv("SNAPSHOT_FILE", raising=False)
        monkeypatch.setenv("DATA_FILE", "/some/path")
        monkeypatch.setenv("RESULTS_DIR", "/some/dir")
        with pytest.raises(ValueError, match="SNAPSHOT_FILE must be set"):
            push_snapshot.main()

    def test_missing_data_file_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Raise ``ValueError`` when DATA_FILE is unset."""
        monkeypatch.setenv("SNAPSHOT_FILE", "/some/path")
        monkeypatch.delenv("DATA_FILE", raising=False)
        monkeypatch.setenv("RESULTS_DIR", "/some/dir")
        with pytest.raises(ValueError, match="DATA_FILE must be set"):
            push_snapshot.main()

    def test_missing_results_dir_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Raise ``ValueError`` when RESULTS_DIR is unset."""
        monkeypatch.setenv("SNAPSHOT_FILE", "/some/path")
        monkeypatch.setenv("DATA_FILE", "/some/path")
        monkeypatch.delenv("RESULTS_DIR", raising=False)
        with pytest.raises(ValueError, match="RESULTS_DIR must be set"):
            push_snapshot.main()

    def test_copy_bundle_migrations_enabled(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Parse COPY_BUNDLE_MIGRATIONS, RETRIES and CONCURRENT_LIMIT from env."""
        monkeypatch.setenv("SNAPSHOT_FILE", str(tmp_path / "snap.json"))
        monkeypatch.setenv("DATA_FILE", str(tmp_path / "data.json"))
        monkeypatch.setenv("RESULTS_DIR", str(tmp_path / "results"))
        monkeypatch.setenv("COPY_BUNDLE_MIGRATIONS", "true")
        monkeypatch.setenv("RETRIES", "5")
        monkeypatch.setenv("CONCURRENT_LIMIT", "10")

        with patch(f"{TASK}.authentication.setup_ca_cert"):
            with patch(f"{TASK}.run") as mock_run:
                push_snapshot.main()

        call_args = mock_run.call_args[0]
        assert call_args[3] == 10  # concurrent_limit
        assert call_args[4] == 5  # retries
        assert call_args[5] is True  # copy_bundle_migrations
