"""Test the gpg_sign_and_push_to_cdn internal task."""

from __future__ import annotations

import json
import logging
import tarfile
from pathlib import Path
from unittest.mock import patch

import pytest

import publish_to_cgw_wrapper
from release_service_utils.tasks.internal.gpg_sign_and_push_to_cdn import (
    main,
    parse_args,
    publish_all_components,
    publish_to_cgw,
    stage_signatures,
)

TASK = "release_service_utils.tasks.internal.gpg_sign_and_push_to_cdn.gpg_sign_and_push_to_cdn"


@pytest.fixture(autouse=True)
def _propagate_release_logger() -> None:
    """Allow caplog to capture records from the 'release' logger."""
    release_logger = logging.getLogger("release")
    release_logger.propagate = True
    yield
    release_logger.propagate = False


# --- parse_args ---


def test_parse_args_required() -> None:
    """Verify all required arguments are accepted."""
    args = parse_args(
        [
            "--snapshot-json",
            '{"components": []}',
            "--signed-artifacts-json",
            "{}",
            "--exodus-gw-env",
            "live",
            "--cgw-hostname",
            "https://cgw.example.com",
        ]
    )
    assert args.exodus_gw_env == "live"
    assert args.cgw_hostname == "https://cgw.example.com"


def test_parse_args_rejects_invalid_env() -> None:
    """Invalid --exodus-gw-env is rejected."""
    with pytest.raises(SystemExit):
        parse_args(
            [
                "--snapshot-json",
                "{}",
                "--signed-artifacts-json",
                "{}",
                "--exodus-gw-env",
                "invalid",
                "--cgw-hostname",
                "https://cgw.example.com",
            ]
        )


@pytest.mark.parametrize(
    ("problem", "diagnostic"),
    [
        ("no results", "No results.json"),
        ("missing file", "not found"),
        ("incomplete entry", "Incomplete signing result"),
        ("unselected file", "unselected.bin"),
        ("duplicate signature", "duplicate signature"),
        ("no signature", "Missing detached signatures"),
        ("link", "unsupported entry type"),
        ("traversal", "under"),
    ],
)
def test_reject_invalid_signing_output(tmp_path: Path, problem: str, diagnostic: str) -> None:
    """Reject partial, conflicting, unrelated or unsafe signed TA contents."""
    original = "binary.tar.gz"
    (tmp_path / original).write_bytes(b"archive")

    def fetch(ref: str, archive: Path, auth: Path) -> None:
        dest = tmp_path / "signer"
        dest.mkdir()
        populate(dest)
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(dest, arcname=".")

    def populate(dest: Path) -> None:
        if problem == "no results":
            return
        entry = {"file": original, "signature_file": "detached"}
        if problem == "link":
            (dest / "actual").write_bytes(b"signature")
            (dest / "detached").symlink_to("actual")
        elif problem != "missing file":
            (dest / "detached").write_bytes(b"signature")
        if problem == "traversal":
            entry["signature_file"] = "../outside"
        elif problem == "unselected file":
            entry["file"] = "unselected.bin"
        elif problem == "incomplete entry":
            entry["file"] = ""
        results = [] if problem == "no signature" else [entry]
        if problem == "duplicate signature":
            results.append(entry)
        (dest / "results.json").write_text(json.dumps({"results": results}))

    with (
        patch(f"{TASK}.oras_blob_fetch", side_effect=fetch),
        pytest.raises((ValueError, RuntimeError), match=diagnostic),
    ):
        stage_signatures(tmp_path, [original], ["oci:out@sha256:signed"])


# --- publish_to_cgw ---


def test_publish_to_cgw_calls_process_component(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """publish_to_cgw calls process_component for cgw-enabled components."""
    cgw_mount = tmp_path / "cgw"
    cgw_mount.mkdir()
    (cgw_mount / "username").write_text("user")
    (cgw_mount / "token").write_text("tok")
    monkeypatch.setenv("CGW_SECRET_MOUNT", str(cgw_mount))

    content_dir = tmp_path / "content"
    content_dir.mkdir()

    components = [
        {"name": "a", "contentGateway": {"productName": "prod"}},
        {"name": "b"},
    ]

    with patch(
        f"{TASK}.publish_to_cgw_wrapper.process_component",
    ) as mock_pc:
        publish_to_cgw(
            components,
            {"a": content_dir},
            {"a": ["binary.tar.gz.sig"]},
            "https://cgw.example.com",
        )

    mock_pc.assert_called_once()
    call_kwargs = mock_pc.call_args.kwargs
    assert call_kwargs["host"] == "https://cgw.example.com"
    assert call_kwargs["session"].headers["Accept"] == "application/json"
    assert call_kwargs["session"].headers["Content-Type"] == "application/json"
    assert call_kwargs["component_index"] == 0
    assert call_kwargs["component"]["contentGateway"]["contentDir"] == str(content_dir)
    files = call_kwargs["component"]["files"]
    assert any(f["source"] == "binary.tar.gz.sig" for f in files)


def test_publish_to_cgw_skips_without_content_gateway(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """publish_to_cgw skips components without contentGateway data."""
    cgw_mount = tmp_path / "cgw"
    cgw_mount.mkdir()
    (cgw_mount / "username").write_text("user")
    (cgw_mount / "token").write_text("tok")
    monkeypatch.setenv("CGW_SECRET_MOUNT", str(cgw_mount))

    components = [{"name": "a"}]

    with patch(
        f"{TASK}.publish_to_cgw_wrapper.process_component",
    ) as mock_pc:
        publish_to_cgw(components, {}, {}, "https://cgw.example.com")

    mock_pc.assert_not_called()


# --- publish_all_components ---


@pytest.fixture
def publish_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Mount test credentials for the CDN and CGW clients."""
    exodus_mount = tmp_path / "exodus"
    exodus_mount.mkdir()
    (exodus_mount / "cert").write_text("CERT")
    (exodus_mount / "key").write_text("KEY")
    (exodus_mount / "url").write_text("https://gw.example.com")
    monkeypatch.setenv("EXODUS_GW_SECRET_MOUNT", str(exodus_mount))

    cgw_mount = tmp_path / "cgw"
    cgw_mount.mkdir()
    (cgw_mount / "username").write_text("user")
    (cgw_mount / "token").write_text("tok")
    monkeypatch.setenv("CGW_SECRET_MOUNT", str(cgw_mount))


def test_publish_all_components_builds_and_pushes(
    tmp_path: Path,
    layered_release: bytes,
    publish_credentials: None,
) -> None:
    """Upload and register the same two root-level files, not the UBI filesystem."""
    name = "e2e-sign-linux-amd64.tar.gz"
    components = [
        {
            "name": "comp-a",
            "containerImage": "quay.io/org/img@sha256:abc",
            "files": [{"source": f"/releases/{name}"}],
            "contentGateway": {
                "productName": "Product",
                "productCode": "P",
                "productVersionName": "1",
            },
        },
    ]

    def fetch(ref: str, archive: Path, auth: Path) -> None:
        assert ref == "quay.io/test/out@sha256:signed"
        dest = tmp_path / "signer"
        dest.mkdir()
        (dest / "signature").write_bytes(b"detached")
        (dest / "results.json").write_text(
            json.dumps({"results": [{"file": name, "signature_file": "signature"}]})
        )
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(dest, arcname=".")

    uploaded = {}

    def upload(content_dir: Path, conf: Path) -> None:
        uploaded.update((p.name, p.read_bytes()) for p in content_dir.iterdir())

    cgw = publish_to_cgw_wrapper.cgw_idempotency

    with (
        patch(f"{TASK}.oras_blob_fetch", side_effect=fetch),
        patch(f"{TASK}.push_files_to_cdn", side_effect=upload),
        patch.object(cgw, "get_product_id", return_value=1),
        patch.object(cgw, "get_version_id", return_value=2),
        patch.object(cgw, "create_files", return_value=([], [], [])) as create,
        patch(f"{TASK}.create_exodus_conf"),
    ):
        publish_all_components(
            components,
            {"comp-a": ["oci:quay.io/test/out@sha256:signed"]},
            "live",
            "https://cgw.example.com",
        )

    assert uploaded == {name: layered_release, f"{name}.sig": b"detached"}
    metadata = create.call_args.kwargs["metadata"]
    assert [row["shortURL"] for row in metadata] == [f"/P/1/{name}", f"/P/1/{name}.sig"]


def test_publish_conflict_writes_failure(
    tmp_path: Path,
    layered_release: bytes,
    publish_credentials: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return zero with a failure result, without publishing conflicting basenames."""
    result = tmp_path / "result"
    monkeypatch.setenv("RESULT_RESULT", str(result))
    component = {
        "name": "conflict",
        "containerImage": "img@sha256:abc",
        "files": [{"source": "/a/tool"}, {"source": "/b/tool"}],
    }
    with (
        patch(f"{TASK}.create_exodus_conf"),
        patch(f"{TASK}.push_files_to_cdn") as cdn,
        patch(f"{TASK}.publish_to_cgw") as cgw,
    ):
        rc = main(
            [
                "prog",
                "--snapshot-json",
                json.dumps({"components": [component]}),
                "--signed-artifacts-json",
                "{}",
                "--exodus-gw-env",
                "pre",
                "--cgw-hostname",
                "https://cgw.example.com",
            ]
        )
    assert rc == 0
    assert "conflict" in result.read_text() and "/b/tool" in result.read_text()
    cdn.assert_not_called()
    cgw.assert_not_called()


def test_publish_all_components_skips_no_container_image(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """publish_all_components skips components without containerImage."""
    exodus_mount = tmp_path / "exodus"
    exodus_mount.mkdir()
    (exodus_mount / "cert").write_text("CERT")
    (exodus_mount / "key").write_text("KEY")
    (exodus_mount / "url").write_text("https://gw.example.com")
    monkeypatch.setenv("EXODUS_GW_SECRET_MOUNT", str(exodus_mount))

    components = [{"name": "comp-a"}]

    with (
        patch(f"{TASK}.extract_component_files") as mock_pull,
        patch(f"{TASK}.push_files_to_cdn"),
        patch(f"{TASK}.publish_to_cgw"),
        patch(f"{TASK}.create_exodus_conf"),
    ):
        publish_all_components(components, {}, "live", "https://cgw.example.com")

    mock_pull.assert_not_called()


# --- main ---


def test_main_succeeds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify main writes Success on a valid run."""
    result_path = tmp_path / "result"
    monkeypatch.setenv("RESULT_RESULT", str(result_path))

    snapshot = {"components": [{"name": "c1", "containerImage": "img@sha256:abc"}]}
    signed = {"c1": ["oci:out@sha256:signed"]}

    with patch(f"{TASK}.publish_all_components"):
        main(
            [
                "prog",
                "--snapshot-json",
                json.dumps(snapshot),
                "--signed-artifacts-json",
                json.dumps(signed),
                "--exodus-gw-env",
                "live",
                "--cgw-hostname",
                "https://cgw.example.com",
            ]
        )

    assert result_path.read_text() == "Success"


def test_main_no_components(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify main writes Success when snapshot has no components."""
    result_path = tmp_path / "result"
    monkeypatch.setenv("RESULT_RESULT", str(result_path))

    with patch(f"{TASK}.publish_all_components") as mock_pub:
        main(
            [
                "prog",
                "--snapshot-json",
                json.dumps({"components": []}),
                "--signed-artifacts-json",
                "{}",
                "--exodus-gw-env",
                "live",
                "--cgw-hostname",
                "https://cgw.example.com",
            ]
        )

    mock_pub.assert_not_called()
    assert result_path.read_text() == "Success"


def test_main_writes_failure_on_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify main writes a failure result and exits 0 on exception."""
    result_path = tmp_path / "result"
    monkeypatch.setenv("RESULT_RESULT", str(result_path))

    snapshot = {"components": [{"name": "c1", "containerImage": "img@sha256:abc"}]}
    signed = {"c1": ["oci:out@sha256:signed"]}

    with patch(
        f"{TASK}.publish_all_components",
        side_effect=RuntimeError("CDN push failed"),
    ):
        rc = main(
            [
                "prog",
                "--snapshot-json",
                json.dumps(snapshot),
                "--signed-artifacts-json",
                json.dumps(signed),
                "--exodus-gw-env",
                "live",
                "--cgw-hostname",
                "https://cgw.example.com",
            ]
        )

    assert rc == 0
    assert "CDN push failed" in result_path.read_text()


def test_main_writes_failure_on_invalid_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify main handles invalid JSON input gracefully."""
    result_path = tmp_path / "result"
    monkeypatch.setenv("RESULT_RESULT", str(result_path))

    rc = main(
        [
            "prog",
            "--snapshot-json",
            "not-json",
            "--signed-artifacts-json",
            "{}",
            "--exodus-gw-env",
            "live",
            "--cgw-hostname",
            "https://cgw.example.com",
        ]
    )

    assert rc == 0
    assert result_path.read_text() != "Success"
