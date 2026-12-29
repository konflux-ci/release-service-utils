"""Unit tests for oras_utils."""

from __future__ import annotations

import io
import json
import subprocess
import tarfile
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

from release_service_utils.helpers import oras_utils
from release_service_utils.helpers.oras_utils import oras_utils as _oras_utils
import pytest

from release_service_utils.helpers.oras_utils.oras_utils import oras_resolve

_AUTH_JSON = "release_service_utils.helpers.oci_auth.oci_auth.auth_json"
_RUN_CMD = "release_service_utils.helpers.oras_utils.oras_utils.run_cmd"

# ---------------------------------------------------------------------------
# oras_resolve
# ---------------------------------------------------------------------------


def test_oras_resolve_calls_select_oci_auth_with_reference() -> None:
    """select-oci-auth is called with the image reference."""
    with patch(_AUTH_JSON, return_value="{}") as mock_auth:
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=0, stdout="sha256:abc\n")
            oras_resolve("registry.io/repo:tag")

    mock_auth.assert_called_once_with("registry.io/repo:tag", check=False, stderr_path=None)


def test_oras_resolve_passes_auth_file_to_oras() -> None:
    """Oras resolve is called with --registry-config pointing to the auth temp file."""
    with patch(_AUTH_JSON, return_value="{}"):
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=0, stdout="sha256:abc\n")
            oras_resolve("registry.io/repo:tag")

    cmd = mock_run.call_args.args[0]
    assert cmd[0] == "oras"
    assert cmd[1] == "resolve"
    assert "--registry-config" in cmd
    assert "registry.io/repo:tag" in cmd


def test_oras_resolve_returns_stripped_digest() -> None:
    """Returns the digest from oras resolve output, stripped of whitespace."""
    with patch(_AUTH_JSON, return_value="{}"):
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=0, stdout="sha256:deadbeef\n")
            result = oras_resolve("registry.io/repo:tag")

    assert result == "sha256:deadbeef"


def test_oras_resolve_raises_on_nonzero_returncode() -> None:
    """Raises RuntimeError when oras resolve exits non-zero."""
    with patch(_AUTH_JSON, return_value="{}"):
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=1, stdout="", stderr="unauthorized")
            with pytest.raises(RuntimeError):
                oras_resolve("registry.io/repo:tag")


def test_oras_resolve_returns_none_when_check_false() -> None:
    """Returns None instead of raising when check=False."""
    with patch(_AUTH_JSON, return_value="{}"):
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=1, stdout="", stderr="not found")
            result = oras_resolve("registry.io/repo:tag", check=False)

    assert result is None


def test_oras_resolve_returns_none_on_empty_output_when_check_false() -> None:
    """Returns None when oras outputs only whitespace (check=False)."""
    with patch(_AUTH_JSON, return_value="{}"):
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=0, stdout="  \n")
            result = oras_resolve("registry.io/repo:tag", check=False)

    assert result is None


def test_oras_resolve_uses_auth_ref_for_select_oci_auth() -> None:
    """auth_ref overrides reference for select-oci-auth."""
    with patch(_AUTH_JSON, return_value="{}") as mock_auth:
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=0, stdout="sha256:abc\n")
            oras_resolve("registry.io/repo:v1", auth_ref="registry.io/repo")

    mock_auth.assert_called_once_with("registry.io/repo", check=False, stderr_path=None)
    assert "registry.io/repo:v1" in mock_run.call_args.args[0]


def test_oras_resolve_requests_empty_auth_fallback() -> None:
    """oras_resolve asks the auth helper to treat lookup failures as empty auth."""
    with patch(_AUTH_JSON, return_value="{}") as mock_auth:
        with patch(_RUN_CMD) as mock_run:
            mock_run.return_value = MagicMock(returncode=0, stdout="sha256:abc\n")
            result = oras_resolve("registry.io/repo:tag")

    assert result == "sha256:abc"
    assert mock_auth.call_args.kwargs["check"] is False


def test_oras_resolve_uses_auth_file_directly(tmp_path: Path) -> None:
    """When auth_file is provided, select-oci-auth is skipped."""
    af = tmp_path / "auth.json"
    af.write_text("{}", encoding="utf-8")
    with patch("release_service_utils.helpers.oras_utils.oras_utils.run_cmd") as mock_run:
        mock_run.return_value = MagicMock(returncode=0, stdout="sha256:abc\n")
        result = oras_resolve("registry.io/repo:tag", auth_file=af)

    assert result == "sha256:abc"
    mock_run.assert_called_once()
    cmd = mock_run.call_args.args[0]
    assert cmd == ["oras", "resolve", "--registry-config", str(af), "registry.io/repo:tag"]


def test_oras_resolve_with_auth_file_returns_none_on_failure(tmp_path: Path) -> None:
    """With auth_file and check=False, returns None on non-zero exit."""
    af = tmp_path / "auth.json"
    af.write_text("{}", encoding="utf-8")
    with patch("release_service_utils.helpers.oras_utils.oras_utils.run_cmd") as mock_run:
        mock_run.return_value = MagicMock(returncode=1, stdout="", stderr="not found")
        result = oras_resolve("registry.io/repo:tag", auth_file=af, check=False)

    assert result is None


def test_oras_resolve_with_auth_file_raises_when_check_true(tmp_path: Path) -> None:
    """With auth_file and check=True, raises RuntimeError on non-zero exit."""
    af = tmp_path / "auth.json"
    af.write_text("{}", encoding="utf-8")
    with patch("release_service_utils.helpers.oras_utils.oras_utils.run_cmd") as mock_run:
        mock_run.return_value = MagicMock(returncode=1, stdout="", stderr="denied")
        with pytest.raises(RuntimeError, match="oras resolve failed"):
            oras_resolve("registry.io/repo:tag", auth_file=af)


# ---------------------------------------------------------------------------
# oras_pull
# ---------------------------------------------------------------------------


def test_oras_pull_runs_select_oci_auth_and_oras(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`oras_pull` writes auth config then pulls the artifact into *download_dir*."""
    calls: list[list[str]] = []
    kwargs_list: list[dict[str, object]] = []

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        calls.append([str(x) for x in cmd])
        kwargs_list.append(kwargs)
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout='{"auths":{}}', stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(oras_utils.subprocess_cmd, "run_cmd", fake_run_cmd)
    stderr_path = tmp_path / "stderr.txt"
    oras_utils.oras_pull("quay.io/org/image@sha256:abc", tmp_path, stderr_path=stderr_path)

    assert calls[0] == ["select-oci-auth", "quay.io/org/image@sha256:abc"]
    assert calls[1][0:3] == ["oras", "pull", "--registry-config"]
    assert calls[1][-1] == "quay.io/org/image@sha256:abc"
    # Both calls must share the same stderr log so failures are diagnosable.
    assert kwargs_list[0]["stderr_path"] == stderr_path
    assert kwargs_list[1]["stderr_path"] == stderr_path
    # The actual pull streams its progress live instead of being buffered until exit.
    assert kwargs_list[1]["stream_stdout"] is True

    oras_utils.oras_pull("quay.io/org/image@sha256:abc", tmp_path, stream_stdout=False)
    assert kwargs_list[-1]["stream_stdout"] is False


def test_oras_pull_with_platform_adds_platform_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Passing *platform* inserts ``--platform`` before the pull spec."""
    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(oras_utils.subprocess_cmd, "run_cmd", fake_run_cmd)
    oras_utils.oras_pull("quay.io/org/image@sha256:abc", tmp_path, platform="linux/amd64")

    assert calls[1][-3:] == ["--platform", "linux/amd64", "quay.io/org/image@sha256:abc"]


def test_oras_pull_without_platform_omits_platform_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No ``--platform`` flag is added when *platform* is not given."""
    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(cmd)
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(oras_utils.subprocess_cmd, "run_cmd", fake_run_cmd)
    oras_utils.oras_pull("quay.io/org/image@sha256:abc", tmp_path)

    assert "--platform" not in calls[1]


def test_oras_pull_select_oci_auth_failure_is_logged_to_stderr_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failing select-oci-auth call logs its reason, not just an exit code."""
    stderr_path = tmp_path / "stderr.txt"
    stderr_path.write_text("", encoding="utf-8")

    def fake_run_cmd(cmd, *, stderr_path=None, **kwargs):  # type: ignore[no-untyped-def]
        if cmd[0] == "select-oci-auth":
            if stderr_path is not None:
                with open(stderr_path, "a", encoding="utf-8") as f:
                    f.write("select-oci-auth: no credentials found for registry\n")
            raise subprocess.CalledProcessError(1, cmd)
        raise AssertionError("oras pull should not run when select-oci-auth fails")

    monkeypatch.setattr(oras_utils.subprocess_cmd, "run_cmd", fake_run_cmd)

    with pytest.raises(subprocess.CalledProcessError):
        oras_utils.oras_pull("quay.io/org/image:tag", tmp_path, stderr_path=stderr_path)

    assert "no credentials found for registry" in stderr_path.read_text(encoding="utf-8")


def test_oras_pull_cleans_up_auth_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Temporary auth file created for oras is removed after pull completes."""
    created: list[Path] = []
    from release_service_utils.helpers.oci_auth import oci_auth as _oci_auth

    original = _oci_auth.file.make_tempfile_path

    def track_tempfile(prefix: str, data: bytes | None = None) -> Path:
        path = original(prefix, data)
        created.append(path)
        return path

    monkeypatch.setattr(_oci_auth.file, "make_tempfile_path", track_tempfile)

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(_oras_utils.subprocess_cmd, "run_cmd", fake_run_cmd)
    oras_utils.oras_pull("quay.io/org/image:tag", tmp_path)

    assert len(created) == 1
    assert not created[0].exists()


def test_oras_pull_raises_when_subprocess_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Subprocess failures propagate to callers after auth file cleanup."""

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
        raise subprocess.CalledProcessError(1, cmd, stderr="oras pull failed")

    monkeypatch.setattr(_oras_utils.subprocess_cmd, "run_cmd", fake_run_cmd)

    with pytest.raises(subprocess.CalledProcessError) as exc_info:
        oras_utils.oras_pull("quay.io/org/image:tag", tmp_path)

    assert exc_info.value.returncode == 1


# ---------------------------------------------------------------------------
# safe_extract_archive
# ---------------------------------------------------------------------------


def _make_tar(path: Path, files: dict[str, bytes]) -> None:
    with tarfile.open(str(path), "w:gz") as tf:
        for name, data in files.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))


def test_safe_extract_archive_extracts_files(tmp_path: Path) -> None:
    """Regular files are extracted into target_dir."""
    archive = tmp_path / "test.tar.gz"
    _make_tar(archive, {"hello.txt": b"hello", "sub/world.txt": b"world"})
    target = tmp_path / "out"
    target.mkdir()
    with tarfile.open(str(archive)) as tf:
        oras_utils.safe_extract_archive(tf, target, "test.tar.gz")
    assert (target / "hello.txt").read_bytes() == b"hello"
    assert (target / "sub" / "world.txt").read_bytes() == b"world"


def test_safe_extract_archive_rejects_path_traversal(tmp_path: Path) -> None:
    """Archives with path traversal entries raise RuntimeError."""
    archive = tmp_path / "bad.tar.gz"
    with tarfile.open(str(archive), "w:gz") as tf:
        info = tarfile.TarInfo(name="../../escape.txt")
        info.size = 4
        tf.addfile(info, io.BytesIO(b"oops"))
    target = tmp_path / "out"
    target.mkdir()
    with tarfile.open(str(archive)) as tf:
        with pytest.raises(RuntimeError, match="unsafe path"):
            oras_utils.safe_extract_archive(tf, target, "bad.tar.gz")


def test_safe_extract_archive_rejects_symlinks(tmp_path: Path) -> None:
    """Archives with symlink entries raise RuntimeError."""
    archive = tmp_path / "sym.tar.gz"
    with tarfile.open(str(archive), "w:gz") as tf:
        info = tarfile.TarInfo(name="link")
        info.type = tarfile.SYMTYPE
        info.linkname = "/etc/passwd"
        tf.addfile(info)
    target = tmp_path / "out"
    target.mkdir()
    with tarfile.open(str(archive)) as tf:
        with pytest.raises(RuntimeError, match="unsupported entry type"):
            oras_utils.safe_extract_archive(tf, target, "sym.tar.gz")


# ---------------------------------------------------------------------------
# os_arch_dir
# ---------------------------------------------------------------------------


def test_os_arch_dir_darwin(tmp_path: Path) -> None:
    """Return the macOS subdirectory under mac_windows_base."""
    result = oras_utils.os_arch_dir(
        "darwin",
        "arm64",
        mac_windows_base=tmp_path / "unsigned",
        linux_base=tmp_path / "linux",
    )
    assert result == tmp_path / "unsigned" / "macos" / "arm64"


def test_os_arch_dir_windows(tmp_path: Path) -> None:
    """Return the windows subdirectory under mac_windows_base."""
    result = oras_utils.os_arch_dir(
        "windows",
        "amd64",
        mac_windows_base=tmp_path / "unsigned",
        linux_base=tmp_path / "linux",
    )
    assert result == tmp_path / "unsigned" / "windows" / "amd64"


def test_os_arch_dir_linux(tmp_path: Path) -> None:
    """Return the linux subdirectory under linux_base."""
    result = oras_utils.os_arch_dir(
        "linux", "amd64", mac_windows_base=tmp_path / "unsigned", linux_base=tmp_path / "linux"
    )
    assert result == tmp_path / "linux" / "amd64"


def test_os_arch_dir_unknown_returns_none(tmp_path: Path) -> None:
    """Return None for an unrecognised OS."""
    result = oras_utils.os_arch_dir(
        "freebsd",
        "amd64",
        mac_windows_base=tmp_path / "unsigned",
        linux_base=tmp_path / "linux",
    )
    assert result is None


# ---------------------------------------------------------------------------
# oras_login
# ---------------------------------------------------------------------------


def test_oras_login_passes_password_via_stdin() -> None:
    """Password is piped via stdin, not on the command line."""
    with patch("subprocess.run") as mock_run:
        mock_run.return_value = Mock(returncode=0)
        oras_utils.oras_login("quay.io", "myuser", "mypass")
    mock_run.assert_called_once()
    cmd = mock_run.call_args[0][0]
    assert "mypass" not in cmd
    assert mock_run.call_args[1]["input"] == "mypass"
    assert "--password-stdin" in cmd


# ---------------------------------------------------------------------------
# oras_push
# ---------------------------------------------------------------------------


def test_oras_push_returns_digest(tmp_path: Path) -> None:
    """Digest is parsed from oras push output."""
    with patch("subprocess.check_output", return_value="Digest: sha256:abc123\n"):
        digest = oras_utils.oras_push("quay.io/org/repo:tag", tmp_path, "macos", "mycomp")
    assert digest == "sha256:abc123"


def test_oras_push_raises_on_missing_digest(tmp_path: Path) -> None:
    """RuntimeError is raised when digest cannot be parsed from oras output."""
    with patch("subprocess.check_output", return_value="no digest here\n"):
        with pytest.raises(RuntimeError, match="Could not extract digest"):
            oras_utils.oras_push("quay.io/org/repo:tag", tmp_path, "macos", "mycomp")


def test_oras_push_raises_runtime_error_with_output(tmp_path: Path) -> None:
    """A failed oras push is raised as RuntimeError containing the command output."""
    error = subprocess.CalledProcessError(
        1, ["oras", "push"], output="unauthorized: access denied\n"
    )
    with (
        patch("subprocess.check_output", side_effect=error),
        pytest.raises(RuntimeError, match="unauthorized: access denied"),
    ):
        oras_utils.oras_push("quay.io/org/repo:tag", tmp_path, "macos", "mycomp")


def test_oras_push_raises_runtime_error_without_output(tmp_path: Path) -> None:
    """A failed push with empty output reports the process exit code."""
    error = subprocess.CalledProcessError(1, ["oras", "push"])
    with (
        patch("subprocess.check_output", side_effect=error),
        pytest.raises(RuntimeError, match="oras push exited 1"),
    ):
        oras_utils.oras_push("quay.io/org/repo:tag", tmp_path, "macos", "mycomp")


def test_oras_push_passes_extra_args(tmp_path: Path) -> None:
    """extra_args are inserted after ``push`` and before the annotation flag."""
    with patch("subprocess.check_output", return_value="Digest: sha256:abc123\n") as mock_out:
        digest = oras_utils.oras_push(
            "quay.io/org/repo:tag",
            tmp_path,
            "macos",
            "mycomp",
            extra_args=["--registry-config", "/tmp/auth.json"],
        )
    assert digest == "sha256:abc123"
    cmd = mock_out.call_args[0][0]
    assert cmd[:4] == ["oras", "push", "--registry-config", "/tmp/auth.json"]
    assert "--annotation=quay.expires-after=1d" in cmd


def _fake_skopeo_copy(
    manifest: dict, blobs: dict[str, bytes], *, calls: list[dict[str, object]] | None = None
):  # type: ignore[no-untyped-def]
    """Build a fake run_cmd that simulates `skopeo copy ... dir:<target>`."""

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        if calls is not None:
            calls.append({"cmd": cmd, **kwargs})
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
        if cmd[0] == "skopeo":
            dir_arg = next(str(a) for a in cmd if str(a).startswith("dir:"))
            target = Path(dir_arg[len("dir:") :])
            target.mkdir(parents=True, exist_ok=True)
            (target / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            for digest, data in blobs.items():
                (target / digest).write_bytes(data)
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected command: {cmd}")

    return fake_run_cmd


def _tar_layer_bytes(name: str, content: bytes) -> bytes:
    """Build a tar layer archive containing one regular file at *name*."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        info = tarfile.TarInfo(name=name)
        info.size = len(content)
        tf.addfile(info, fileobj=io.BytesIO(content))
    return buf.getvalue()


def test_extract_disk_image_files_flat_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Flat OCI artifacts are matched to layers by title annotation, like `oras pull`."""
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [
            {
                "digest": "sha256:aaa",
                "annotations": {"org.opencontainers.image.title": "test-disk-image.raw"},
            }
        ],
    }
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(manifest, {"aaa": b"disk content"}),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:abc", ["test-disk-image.raw"], destination
    )

    assert (destination / "test-disk-image.raw").read_bytes() == b"disk content"


def test_extract_disk_image_files_streams_skopeo_copy_stdout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`skopeo copy` streams live progress instead of buffering it until exit."""
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [
            {
                "digest": "sha256:aaa",
                "annotations": {"org.opencontainers.image.title": "test-disk-image.raw"},
            }
        ],
    }
    calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(manifest, {"aaa": b"disk content"}, calls=calls),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:abc", ["test-disk-image.raw"], destination
    )

    skopeo_call = next(c for c in calls if c["cmd"][0] == "skopeo")
    assert skopeo_call["stream_stdout"] is True


def test_extract_disk_image_files_layered_image(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Normal layered images (e.g. docker-build-oci-ta) are extracted via tar."""
    manifest = {
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json"},
        "layers": [{"digest": "sha256:bbb"}],
    }
    layer_bytes = _tar_layer_bytes("releases/test-disk-image.raw", b"real disk bytes")
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(manifest, {"bbb": layer_bytes}),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:def",
        ["/releases/test-disk-image.raw"],
        destination,
    )

    assert (
        destination / "releases" / "test-disk-image.raw"
    ).read_bytes() == b"real disk bytes"


def test_extract_disk_image_files_layered_image_later_layer_wins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later layer's copy of a path overwrites an earlier layer's, like overlayfs."""
    manifest = {
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json"},
        "layers": [{"digest": "sha256:ccc"}, {"digest": "sha256:ddd"}],
    }
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(
            manifest,
            {
                "ccc": _tar_layer_bytes("releases/disk.raw", b"old"),
                "ddd": _tar_layer_bytes("releases/disk.raw", b"new"),
            },
        ),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:ghi", ["releases/disk.raw"], destination
    )

    assert (destination / "releases" / "disk.raw").read_bytes() == b"new"


def test_extract_disk_image_files_missing_file_is_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A wanted file absent from the image is silently skipped, not an error."""
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [],
    }
    monkeypatch.setattr(oras_utils.subprocess_cmd, "run_cmd", _fake_skopeo_copy(manifest, {}))

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:jkl", ["missing.raw"], destination
    )

    assert not (destination / "missing.raw").exists()


def test_extract_disk_image_files_skips_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Symlink tar entries are never extracted, even if the name matches."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        info = tarfile.TarInfo(name="releases/disk.raw")
        info.type = tarfile.SYMTYPE
        info.linkname = "/etc/passwd"
        tf.addfile(info)

    manifest = {
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json"},
        "layers": [{"digest": "sha256:eee"}],
    }
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(manifest, {"eee": buf.getvalue()}),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:mno", ["releases/disk.raw"], destination
    )

    assert not (destination / "releases" / "disk.raw").exists()


def test_extract_disk_image_files_rejects_path_traversal(tmp_path: Path) -> None:
    """A wanted source escaping the destination directory is rejected up front."""
    destination = tmp_path / "dest"
    destination.mkdir()

    with pytest.raises(ValueError, match=r"\.\."):
        oras_utils.extract_disk_image_files(
            "quay.io/org/image@sha256:pqr", ["../../etc/passwd"], destination
        )


def test_extract_disk_image_files_layered_image_whiteout_removes_earlier_layer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later layer's `.wh.<name>` whiteout removes an earlier layer's copy."""
    manifest = {
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json"},
        "layers": [{"digest": "sha256:fff"}, {"digest": "sha256:ggg"}],
    }
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(
            manifest,
            {
                "fff": _tar_layer_bytes("releases/disk.raw", b"old"),
                "ggg": _tar_layer_bytes("releases/.wh.disk.raw", b""),
            },
        ),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:stu", ["releases/disk.raw"], destination
    )

    assert not (destination / "releases" / "disk.raw").exists()


def test_extract_disk_image_files_layered_image_opaque_whiteout_removes_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later layer's opaque-directory marker removes all wanted files under it."""
    manifest = {
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json"},
        "layers": [{"digest": "sha256:hhh"}, {"digest": "sha256:iii"}],
    }
    monkeypatch.setattr(
        oras_utils.subprocess_cmd,
        "run_cmd",
        _fake_skopeo_copy(
            manifest,
            {
                "hhh": _tar_layer_bytes("releases/disk.raw", b"old"),
                "iii": _tar_layer_bytes("releases/.wh..wh..opq", b""),
            },
        ),
    )

    destination = tmp_path / "dest"
    destination.mkdir()
    oras_utils.extract_disk_image_files(
        "quay.io/org/image@sha256:vwx", ["releases/disk.raw"], destination
    )

    assert not (destination / "releases" / "disk.raw").exists()


def test_oras_manifest_fetch_returns_stdout(tmp_path: Path) -> None:
    """oras_manifest_fetch returns the raw manifest JSON string."""
    auth = tmp_path / "auth.json"
    auth.write_text("{}")
    with patch("release_service_utils.helpers.oras_utils.oras_utils.run_cmd") as mock_run:
        mock_run.return_value = MagicMock(stdout='{"layers": []}')
        result = oras_utils.oras_manifest_fetch("quay.io/org/img@sha256:abc", auth)
    assert result == '{"layers": []}'
    cmd = mock_run.call_args.args[0]
    assert cmd[:3] == ["oras", "manifest", "fetch"]
    assert "--registry-config" in cmd
    assert "quay.io/org/img@sha256:abc" in cmd


def test_oras_manifest_fetch_with_platform(tmp_path: Path) -> None:
    """When platform is given, --platform is passed to oras."""
    auth = tmp_path / "auth.json"
    auth.write_text("{}")
    with patch("release_service_utils.helpers.oras_utils.oras_utils.run_cmd") as mock_run:
        mock_run.return_value = MagicMock(stdout="{}")
        oras_utils.oras_manifest_fetch(
            "quay.io/org/img@sha256:abc", auth, platform="linux/amd64"
        )
    cmd = mock_run.call_args.args[0]
    idx = cmd.index("--platform")
    assert cmd[idx + 1] == "linux/amd64"


def test_oras_blob_fetch_runs_oras(tmp_path: Path) -> None:
    """oras_blob_fetch runs the expected oras blob fetch command."""
    auth = tmp_path / "auth.json"
    auth.write_text("{}")
    output = tmp_path / "blob.gz"
    with patch("release_service_utils.helpers.oras_utils.oras_utils.run_cmd") as mock_run:
        mock_run.return_value = MagicMock()
        oras_utils.oras_blob_fetch("quay.io/org/img@sha256:abc", output, auth)
    cmd = mock_run.call_args.args[0]
    assert cmd[:3] == ["oras", "blob", "fetch"]
    assert str(output) in cmd
    assert "quay.io/org/img@sha256:abc" in cmd
    mock_run.assert_called_once()


def test_oras_blob_fetch_obtains_auth_when_omitted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When auth_file is omitted, select-oci-auth runs and the temp file is removed."""
    calls: list[list[str]] = []
    created: list[Path] = []
    original = _oras_utils.file.make_tempfile_path

    def track_tempfile(prefix: str, data: bytes | None = None) -> Path:
        path = original(prefix, data)
        created.append(path)
        return path

    monkeypatch.setattr(_oras_utils.file, "make_tempfile_path", track_tempfile)

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        calls.append([str(x) for x in cmd])
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout='{"auths":{}}', stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(_oras_utils, "run_cmd", fake_run_cmd)
    output = tmp_path / "signed-rpms"
    oras_utils.oras_blob_fetch("quay.io/org/img@sha256:abc", output)

    assert calls[0] == ["select-oci-auth", "quay.io/org/img@sha256:abc"]
    assert calls[1][:3] == ["oras", "blob", "fetch"]
    assert calls[1][-1] == "quay.io/org/img@sha256:abc"
    assert str(output) in calls[1]
    assert len(created) == 1
    assert not created[0].exists()


def test_oras_blob_fetch_cleans_up_auth_when_select_oci_auth_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Temporary auth file is removed when select-oci-auth fails."""
    created: list[Path] = []
    original = _oras_utils.file.make_tempfile_path

    def track_tempfile(prefix: str, data: bytes | None = None) -> Path:
        path = original(prefix, data)
        created.append(path)
        return path

    monkeypatch.setattr(_oras_utils.file, "make_tempfile_path", track_tempfile)

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        raise subprocess.CalledProcessError(1, cmd, stderr="no credentials")

    monkeypatch.setattr(_oras_utils, "run_cmd", fake_run_cmd)
    with pytest.raises(subprocess.CalledProcessError):
        oras_utils.oras_blob_fetch("quay.io/org/img@sha256:abc", tmp_path / "blob")
    assert len(created) == 1
    assert not created[0].exists()


def test_oras_blob_fetch_cleans_up_auth_when_fetch_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Temporary auth file is removed when blob fetch fails."""
    created: list[Path] = []
    original = _oras_utils.file.make_tempfile_path

    def track_tempfile(prefix: str, data: bytes | None = None) -> Path:
        path = original(prefix, data)
        created.append(path)
        return path

    monkeypatch.setattr(_oras_utils.file, "make_tempfile_path", track_tempfile)

    def fake_run_cmd(cmd, **kwargs):  # type: ignore[no-untyped-def]
        if cmd[0] == "select-oci-auth":
            return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")
        raise subprocess.CalledProcessError(1, cmd, stderr="oras blob fetch failed")

    monkeypatch.setattr(_oras_utils, "run_cmd", fake_run_cmd)
    with pytest.raises(subprocess.CalledProcessError):
        oras_utils.oras_blob_fetch("quay.io/org/img@sha256:abc", tmp_path / "blob")
    assert len(created) == 1
    assert not created[0].exists()


class TestOrasCp:
    """Test oras_cp helper."""

    def test_basic_copy(self, tmp_path: Path) -> None:
        """Build a non-recursive ``oras cp`` command with both auth files."""
        from_auth = tmp_path / "from.json"
        to_auth = tmp_path / "to.json"
        from_auth.write_text("{}", encoding="utf-8")
        to_auth.write_text("{}", encoding="utf-8")
        with patch.object(_oras_utils.subprocess_cmd, "run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
            oras_utils.oras_cp("src", "dst", from_auth=from_auth, to_auth=to_auth)
        cmd = mock_run.call_args[0][0]
        assert cmd[0] == "oras"
        assert cmd[1] == "cp"
        assert "-r" not in cmd

    def test_recursive_with_platform(self, tmp_path: Path) -> None:
        """Build a recursive ``oras cp`` command with a platform filter."""
        from_auth = tmp_path / "from.json"
        to_auth = tmp_path / "to.json"
        from_auth.write_text("{}", encoding="utf-8")
        to_auth.write_text("{}", encoding="utf-8")
        with patch.object(_oras_utils.subprocess_cmd, "run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")
            oras_utils.oras_cp(
                "src",
                "dst",
                from_auth=from_auth,
                to_auth=to_auth,
                recursive=True,
                platform="linux/amd64",
            )
        cmd = mock_run.call_args[0][0]
        assert "-r" in cmd
        assert "--platform" in cmd
        assert "linux/amd64" in cmd


@pytest.mark.parametrize(
    "name, expected",
    [
        ("oc-mirror-rhel9-linux-amd64.tar.gz", "oc-mirror-rhel9-linux-amd64"),
        ("oc-mirror-rhel8-linux-amd64.tar.gz", "oc-mirror-rhel8-linux-amd64"),
        ("simple.zip", "simple"),
        ("no-ext", "no-ext"),
        ("image.qcow2", "image"),
    ],
)
def test_archive_stem(name: str, expected: str) -> None:
    """Strip a trailing .tar.gz (or other) extension to form a directory-friendly stem."""
    assert oras_utils.archive_stem(name) == expected


def test_copy_all_flat_artifact_files_extracts_blobs(tmp_path: Path) -> None:
    """Copy all blobs from a flat ORAS artifact by title annotation."""
    image_dir = tmp_path / "image"
    image_dir.mkdir()
    (image_dir / "aabbcc").write_bytes(b"binary-data")
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [
            {
                "digest": "sha256:aabbcc",
                "annotations": {
                    "org.opencontainers.image.title": "tool.bin",
                },
            }
        ],
    }
    dest = tmp_path / "out"
    dest.mkdir()
    oras_utils.copy_all_flat_artifact_files(manifest, image_dir, dest)
    assert (dest / "tool.bin").read_bytes() == b"binary-data"


def test_copy_all_flat_artifact_files_rejects_traversal(tmp_path: Path) -> None:
    """Reject titles with '..' path segments."""
    image_dir = tmp_path / "image"
    image_dir.mkdir()
    (image_dir / "abc").write_bytes(b"evil")
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [
            {
                "digest": "sha256:abc",
                "annotations": {
                    "org.opencontainers.image.title": "../../../etc/passwd",
                },
            }
        ],
    }
    dest = tmp_path / "out"
    dest.mkdir()
    with pytest.raises(RuntimeError, match="unsafe title"):
        oras_utils.copy_all_flat_artifact_files(manifest, image_dir, dest)


def test_copy_all_flat_artifact_files_skips_missing_title(
    tmp_path: Path,
) -> None:
    """Skip layers without a title annotation."""
    image_dir = tmp_path / "image"
    image_dir.mkdir()
    (image_dir / "abc").write_bytes(b"data")
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [{"digest": "sha256:abc", "annotations": {}}],
    }
    dest = tmp_path / "out"
    dest.mkdir()
    oras_utils.copy_all_flat_artifact_files(manifest, image_dir, dest)
    assert list(dest.iterdir()) == []


def test_copy_all_flat_artifact_files_normalizes_prefix(
    tmp_path: Path,
) -> None:
    """Strip leading slashes and './' from titles."""
    image_dir = tmp_path / "image"
    image_dir.mkdir()
    (image_dir / "aaa").write_bytes(b"one")
    (image_dir / "bbb").write_bytes(b"two")
    manifest = {
        "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
        "layers": [
            {
                "digest": "sha256:aaa",
                "annotations": {
                    "org.opencontainers.image.title": "/file1.bin",
                },
            },
            {
                "digest": "sha256:bbb",
                "annotations": {
                    "org.opencontainers.image.title": "././file2.bin",
                },
            },
        ],
    }
    dest = tmp_path / "out"
    dest.mkdir()
    oras_utils.copy_all_flat_artifact_files(manifest, image_dir, dest)
    assert (dest / "file1.bin").read_bytes() == b"one"
    assert (dest / "file2.bin").read_bytes() == b"two"


def test_copy_all_layered_image_files_extracts_layers(
    tmp_path: Path,
) -> None:
    """Extract all files from tar layers."""
    image_dir = tmp_path / "image"
    image_dir.mkdir()
    tar_path = image_dir / "layerdata"
    _make_tar(tar_path, {"hello.txt": b"world"})
    manifest = {
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
        },
        "layers": [{"digest": "sha256:layerdata"}],
    }
    dest = tmp_path / "out"
    dest.mkdir()
    oras_utils.copy_all_layered_image_files(manifest, image_dir, dest)
    assert (dest / "hello.txt").read_bytes() == b"world"


def test_copy_all_layered_image_files_skips_missing_layer(
    tmp_path: Path,
) -> None:
    """Skip layers whose blob file does not exist."""
    image_dir = tmp_path / "image"
    image_dir.mkdir()
    manifest = {
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
        },
        "layers": [{"digest": "sha256:nonexistent"}],
    }
    dest = tmp_path / "out"
    dest.mkdir()
    oras_utils.copy_all_layered_image_files(manifest, image_dir, dest)
    assert list(dest.iterdir()) == []


def _serve_flat_image(monkeypatch: pytest.MonkeyPatch, titles: list[str | None]) -> None:
    def copy(image: str, dest: Path, **kwargs: object) -> None:
        layers = []
        for i, title in enumerate(titles):
            (dest / str(i)).write_bytes(f"blob {i}".encode())
            layers.append(
                {
                    "digest": f"sha256:{i}",
                    "annotations": {"org.opencontainers.image.title": title},
                }
            )
        manifest = {
            "config": {"mediaType": oras_utils.FLAT_ARTIFACT_CONFIG_MEDIA_TYPE},
            "layers": layers,
        }
        (dest / "manifest.json").write_text(json.dumps(manifest))

    monkeypatch.setattr(_oras_utils.skopeo, "copy", copy)


@pytest.mark.parametrize(
    ("sources", "expected"),
    [
        (["/releases/tool", "/releases/notes"], {"tool": b"blob 0", "notes": b"blob 1"}),
        ([], {"tool": b"blob 0", "notes": b"blob 1", "other": b"blob 2"}),
    ],
)
def test_flat_signing_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sources: list[str], expected: dict
) -> None:
    """Select exact or basename-only titles; take all titled blobs only when unmapped."""
    _serve_flat_image(monkeypatch, ["./releases/tool", "notes", "/other", None])
    component = {"containerImage": "image", "files": [{"source": s} for s in sources]}
    dest = tmp_path / "payload"
    names = oras_utils.extract_component_files(component, dest)
    assert names == list(expected)
    assert {p.name: p.read_bytes() for p in dest.iterdir()} == expected


@pytest.mark.parametrize(
    ("titles", "sources", "error"),
    [
        (["a/tool", "b/tool"], ["tool"], "Ambiguous"),
        (["./tool", "tool"], ["tool"], "Duplicate"),
        (["b/tool"], ["a/tool"], "/a/tool"),
        (["one", "one.sig"], [], "Conflicting"),
        (["../unsafe"], [], r"\.\."),
        (["valid"], ["missing"], "/missing"),
    ],
)
def test_flat_signing_rejects_invalid_selection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    titles: list[str],
    sources: list[str],
    error: str,
) -> None:
    """Never guess between ambiguous titles, escape the root or publish a partial selection."""
    _serve_flat_image(monkeypatch, titles)
    component = {"containerImage": "image", "files": [{"source": s} for s in sources]}
    with pytest.raises(ValueError, match=error):
        oras_utils.extract_component_files(component, tmp_path / "payload")


def test_flat_exact_title_disambiguates_basename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use the mapped full title even when other blobs share its basename."""
    _serve_flat_image(monkeypatch, ["one/tool", "two/tool"])
    component = {"containerImage": "image", "files": [{"source": "/./two//tool"}]}
    dest = tmp_path / "payload"
    oras_utils.extract_component_files(component, dest)
    assert {p.name: p.read_bytes() for p in dest.iterdir()} == {"tool": b"blob 1"}


@pytest.mark.parametrize(
    ("replacement", "kind"),
    [
        ("releases/disk", tarfile.SYMTYPE),
        ("releases/disk", tarfile.LNKTYPE),
        ("releases/disk", tarfile.DIRTYPE),
        ("releases/disk", tarfile.FIFOTYPE),
        ("releases", tarfile.SYMTYPE),
        ("releases/disk/child", tarfile.REGTYPE),
        ("releases/.wh.disk", tarfile.REGTYPE),
        (".wh.releases", tarfile.REGTYPE),
        ("releases/.wh..wh..opq", tarfile.REGTYPE),
    ],
)
def test_signing_rejects_hidden_lower_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replacement: str, kind: bytes
) -> None:
    """Do not release stale bytes when an upper layer removes or changes a mapped path."""

    def copy(image: str, dest: Path, **kwargs: object) -> None:
        (dest / "base").write_bytes(_tar_layer_bytes("releases/disk", b"stale"))
        with tarfile.open(dest / "upper", "w") as layer:
            entry = tarfile.TarInfo(replacement)
            entry.type = kind
            if entry.issym() or entry.islnk():
                entry.linkname = "elsewhere"
            layer.addfile(entry)
        (dest / "manifest.json").write_text(
            json.dumps({"layers": [{"digest": "sha256:base"}, {"digest": "sha256:upper"}]})
        )

    monkeypatch.setattr(_oras_utils.skopeo, "copy", copy)
    component = {"containerImage": "image", "files": [{"source": "/releases/disk"}]}
    with pytest.raises(ValueError, match="/releases/disk"):
        oras_utils.extract_component_files(component, tmp_path / "payload")


def test_whiteout_only_hides_lower_layers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the same layer's replacement even if an opaque marker follows it in the tar."""

    def copy(image: str, dest: Path, **kwargs: object) -> None:
        with tarfile.open(dest / "upper", "w") as layer:
            entry = tarfile.TarInfo("releases/tool")
            entry.size = 3
            layer.addfile(entry, io.BytesIO(b"new"))
            layer.addfile(tarfile.TarInfo("releases/.wh..wh..opq"))
        (dest / "base").write_bytes(_tar_layer_bytes("releases/tool", b"old"))
        (dest / "manifest.json").write_text(
            json.dumps({"layers": [{"digest": "sha256:base"}, {"digest": "sha256:upper"}]})
        )

    monkeypatch.setattr(_oras_utils.skopeo, "copy", copy)
    component = {"containerImage": "image", "files": [{"source": "/releases/tool"}]}
    dest = tmp_path / "payload"
    oras_utils.extract_component_files(component, dest)
    assert (dest / "tool").read_bytes() == b"new"
