"""Tests for sign_mac.py."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from unittest import mock

import pytest

from release_service_utils.helpers.sign_mac import sign_mac

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _setup_mounts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ssh_key = tmp_path / "mac_ssh"
    ssh_key.mkdir()
    (ssh_key / "mac_id_rsa").write_text("FAKE_KEY")
    (ssh_key / "mac_fingerprint").write_text("FAKE_FP")
    monkeypatch.setattr(sign_mac, "MAC_SSH_KEY_MOUNT", ssh_key)

    host_creds = tmp_path / "mac_host"
    host_creds.mkdir()
    (host_creds / "username").write_text("macuser")
    (host_creds / "host").write_text("mac-host.example.com")
    monkeypatch.setattr(sign_mac, "MAC_HOST_CREDS_MOUNT", host_creds)

    signing_creds = tmp_path / "mac_signing"
    signing_creds.mkdir()
    (signing_creds / "keychain_password").write_text("kpwd")
    (signing_creds / "signing_identity").write_text("My Identity")
    (signing_creds / "apple_id").write_text("dev@example.com")
    (signing_creds / "team_id").write_text("TEAMID123")
    (signing_creds / "app_specific_password").write_text("app-pwd")
    monkeypatch.setattr(sign_mac, "MAC_SIGNING_CREDS_MOUNT", signing_creds)

    quay = tmp_path / "quay"
    quay.mkdir()
    (quay / "username").write_text("quser")
    (quay / "password").write_text("qpass")
    monkeypatch.setattr(sign_mac, "QUAY_SECRET_MOUNT", quay)

    dest_quay = tmp_path / "dest_quay"
    dest_quay.mkdir(exist_ok=True)
    (dest_quay / "-prod-username").write_text("dest-user")
    (dest_quay / "-prod-password").write_text("dest-pass")
    (dest_quay / "my-tenant-prod-username").write_text("dest-user")
    (dest_quay / "my-tenant-prod-password").write_text("dest-pass")
    monkeypatch.setattr(sign_mac, "DEST_QUAY_SECRET_MOUNT", dest_quay)


def test_read_destination_quay_credentials_uses_component_pair(tmp_path: Path) -> None:
    """Read component-specific destination credentials when both files exist."""
    (tmp_path / "my-tenant-prod-username").write_text("component-user")
    (tmp_path / "my-tenant-prod-password").write_text("component-pass")

    assert sign_mac.read_destination_quay_credentials(tmp_path, "my-tenant", "prod") == (
        "component-user",
        "component-pass",
    )


def test_read_destination_quay_credentials_falls_back_to_generic_pair(
    tmp_path: Path,
) -> None:
    """Read generic destination credentials when component files are absent."""
    (tmp_path / "username").write_text("generic-user")
    (tmp_path / "password").write_text("generic-pass")

    assert sign_mac.read_destination_quay_credentials(tmp_path, "my-tenant", "prod") == (
        "generic-user",
        "generic-pass",
    )


def test_read_destination_quay_credentials_rejects_partial_component_pair(
    tmp_path: Path,
) -> None:
    """Raise when only one component-specific credential file exists."""
    username_path = tmp_path / "my-tenant-prod-username"
    username_path.write_text("component-user")

    with pytest.raises(FileNotFoundError, match="my-tenant-prod-password"):
        sign_mac.read_destination_quay_credentials(tmp_path, "my-tenant", "prod")


# ---------------------------------------------------------------------------
# _get_entitlements_artifact_name
# ---------------------------------------------------------------------------


def test_get_entitlements_artifact_name_from_staged() -> None:
    """Return entitlementsArtifact found in staged.files."""
    component = {"staged": {"files": [{"entitlementsArtifact": "entitlements.plist"}]}}
    assert sign_mac._get_entitlements_artifact_name(component) == "entitlements.plist"


def test_get_entitlements_artifact_name_from_files() -> None:
    """Return entitlementsArtifact found in files."""
    component = {"files": [{"entitlementsArtifact": "entitlements.plist"}]}
    assert sign_mac._get_entitlements_artifact_name(component) == "entitlements.plist"


def test_get_entitlements_artifact_name_none() -> None:
    """None returned when no entitlementsArtifact in any file entry."""
    component = {
        "staged": {"files": [{"source": "app.tar.gz"}]},
        "files": [{"source": "app.tar.gz"}],
    }
    assert sign_mac._get_entitlements_artifact_name(component) is None


# ---------------------------------------------------------------------------
# _push_entitlements_artifact
# ---------------------------------------------------------------------------


def test_push_entitlements_artifact_success(tmp_path: Path) -> None:
    """Entitlements file is pushed via oras and reference is returned."""
    component = {"staged": {"files": [{"entitlementsArtifact": "ent.plist"}]}}
    comp_dir = tmp_path / "comp"
    comp_dir.mkdir()
    (comp_dir / "ent.plist").write_text("fake-entitlements")

    with mock.patch(
        "release_service_utils.helpers.oras_utils.oras_push", return_value="sha256:ent123"
    ) as mock_push:
        ref = sign_mac._push_entitlements_artifact(
            component, comp_dir, "quay.io/org", "mycomp", "uid-123"
        )

    assert ref == "quay.io/org/unsigned/mycomp@sha256:ent123"
    mock_push.assert_called_once_with(
        "quay.io/org/unsigned/mycomp:uid-123-entitlements",
        comp_dir,
        "ent.plist",
        "mycomp",
    )


def test_push_entitlements_artifact_raises_when_configured_but_missing(
    tmp_path: Path,
) -> None:
    """RuntimeError is raised when entitlements artifact is configured but file is absent."""
    component = {"staged": {"files": [{"entitlementsArtifact": "missing.plist"}]}}
    comp_dir = tmp_path / "comp"
    comp_dir.mkdir()

    with pytest.raises(RuntimeError, match="not found"):
        sign_mac._push_entitlements_artifact(
            component, comp_dir, "quay.io/org", "mycomp", "uid-123"
        )


def test_push_entitlements_artifact_no_artifact() -> None:
    """Empty string returned when component has no entitlements artifact."""
    component = {"files": [{"source": "app.tar.gz"}]}
    ref = sign_mac._push_entitlements_artifact(
        component, Path("/fake"), "quay.io/org", "mycomp", "uid-123"
    )
    assert ref == ""


# ---------------------------------------------------------------------------
# _build_signing_script
# ---------------------------------------------------------------------------


def test_build_signing_script_contains_key_commands() -> None:
    """Generated signing script includes codesign, notarytool, oras pull/push, and keys."""
    script = sign_mac._build_signing_script(
        quay_url="quay.io/org",
        quay_user="user",
        quay_pass="pass",
        component_name="prod",
        unsigned_digest="sha256:abc",
        pipeline_run_uid="uid-123",
        temp_dir="/tmp/uid-123_prod",
        binary_path="/tmp/uid-123_prod/unsigned",
        zip_path="/tmp/uid-123_prod/signed_content.zip",
        digest_file="/tmp/uid-123_prod/push_digest.txt",
        keychain_password="kpwd",
        signing_identity="My Identity",
        apple_id="dev@example.com",
        team_id="TEAMID123",
        app_specific_password="app-pwd",
    )
    assert "xcrun codesign" in script
    assert "xcrun notarytool" in script
    assert "oras pull" in script
    assert "oras push" in script
    assert "sha256:abc" in script
    assert "uid-123-mac" in script
    assert "My Identity" in script


def test_build_signing_script_guards_against_silent_digest_failures() -> None:
    """Generated script uses pipefail and aborts if the signed digest extraction is empty."""
    script = sign_mac._build_signing_script(
        quay_url="quay.io/org",
        quay_user="user",
        quay_pass="pass",
        component_name="prod",
        unsigned_digest="sha256:abc",
        pipeline_run_uid="uid-123",
        temp_dir="/tmp/uid-123_prod",
        binary_path="/tmp/uid-123_prod/unsigned",
        zip_path="/tmp/uid-123_prod/signed_content.zip",
        digest_file="/tmp/uid-123_prod/push_digest.txt",
        keychain_password="kpwd",
        signing_identity="My Identity",
        apple_id="dev@example.com",
        team_id="TEAMID123",
        app_specific_password="app-pwd",
    )
    # Without pipefail, a `grep` miss in the digest-extraction pipeline would be masked
    # by the trailing `awk` succeeding on empty input.
    assert "set -euxo pipefail" in script
    assert 'if [ -z "$SIGNED_DIGEST" ]; then' in script


# ---------------------------------------------------------------------------
# _ssh_opts
# ---------------------------------------------------------------------------


def test_ssh_opts_returns_list() -> None:
    """Returned SSH options list includes identity file, IdentitiesOnly, and known hosts."""
    opts = sign_mac._ssh_opts("/tmp/.ssh/id_rsa", "/tmp/.ssh/known_hosts")
    assert "-i" in opts
    assert "/tmp/.ssh/id_rsa" in opts
    assert "IdentitiesOnly=yes" in opts


# ---------------------------------------------------------------------------
# run
# ---------------------------------------------------------------------------


def _patch_ssh_setup(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patch all filesystem ops that touch the hardcoded /tmp/.ssh path."""
    monkeypatch.setattr(
        "pathlib.Path.chmod",
        lambda self, mode, **kw: None,
    )


def test_run_skips_component_without_has_mac(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A component without a has_mac flag file is skipped with an INFO log message."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {"components": [{"name": "prod", "containerImage": "q.io/prod@sha256:abc"}]}
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    # No has_mac file

    with (
        caplog.at_level(
            logging.INFO, logger="release_service_utils.helpers.sign_mac.sign_mac"
        ),
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run"),
    ):
        sign_mac.run("quay.io/org", "uid-123")

    assert "skipping Mac signing" in caplog.text


def test_run_happy_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Signed digest is written to signed_mac_digest.txt after a successful Mac signing run."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    # signed digest written back
    signed_digest_content = "sha256:signed"

    def fake_subprocess_run(cmd, **kwargs):
        # When it's the scp that copies the digest back, create the file
        if cmd[0] == "scp" and "push_digest.txt" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text(signed_digest_content)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.check_call"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
    ):
        sign_mac.run("quay.io/org", "uid-123")

    assert (comp_dir / "signed_mac_digest.txt").read_text() == signed_digest_content


def test_run_raises_on_ssh_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """RuntimeError with 'Mac signing failed' is raised when the remote SSH command fails."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    def fake_subprocess_run(cmd, **kwargs):
        # The first subprocess.run is the SSH signing call; fail it
        if cmd[0] == "ssh" and len(cmd) >= 4 and "bash" in cmd:
            return mock.Mock(returncode=1)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.check_call"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
    ):
        with pytest.raises(RuntimeError, match="Mac signing failed"):
            sign_mac.run("quay.io/org", "uid-123")


def test_run_default_scp_digest_failure_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """RuntimeError raised when SCP of push_digest.txt fails in default script path."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    def fake_subprocess_run(cmd, **kwargs):
        if cmd[0] == "scp" and "push_digest.txt" in " ".join(cmd):
            return mock.Mock(returncode=1)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.check_call"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
        pytest.raises(RuntimeError, match="scp of signed digest"),
    ):
        sign_mac.run("quay.io/org", "uid-123")


def test_run_default_cleanup_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Warning logged when remote cleanup fails in default script path."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    def fake_subprocess_run(cmd, **kwargs):
        if cmd[0] == "scp" and "push_digest.txt" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text("sha256:signed")
            return mock.Mock(returncode=0)
        if cmd[0] == "ssh" and "rm -rf" in " ".join(cmd):
            return mock.Mock(returncode=1)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.check_call"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
        caplog.at_level("WARNING"),
    ):
        sign_mac.run("quay.io/org", "uid-123")

    assert "Remote cleanup failed" in caplog.text


# ---------------------------------------------------------------------------
# _run_custom_script (custom signing script path)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("script_base", ["/opt", None])
def test_run_custom_signing_skips_component_without_has_mac(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    script_base: str | None,
) -> None:
    """Skip components without Mac content even when no script base is configured."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()

    with (
        caplog.at_level(logging.INFO),
        mock.patch("shutil.copy2"),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base=script_base,
        )

    assert "skipping Mac signing" in caplog.text


def test_run_custom_signing_selects_script_identity_and_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Route package, app, and binary components to their wrappers and identities."""
    components = [
        {
            "name": "package-component",
            "signingOptions": {"artifactType": "pkg", "notarize": True},
        },
        {
            "name": "bar",
            "signingOptions": {
                "artifactType": "app",
                "buildDmg": True,
                "notarize": True,
            },
        },
        {
            "name": "binary-component",
            "signingOptions": {"artifactType": "binary"},
        },
    ]
    monkeypatch.setenv("SNAPSHOT_JSON", json.dumps({"components": components}))
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    (sign_mac.DEST_QUAY_SECRET_MOUNT / "username").write_text("dest-user")
    (sign_mac.DEST_QUAY_SECRET_MOUNT / "password").write_text("dest-pass")
    for component in components:
        component_dir = tmp_path / component["name"]
        component_dir.mkdir()
        (component_dir / "has_mac").touch()
        (component_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
    ):
        sign_mac.run_custom_signing(
            "quay.io/org", "uid-123", signing_script_base="/opt/mac-signing"
        )

    pkg, app, binary = (call.kwargs for call in run_script.call_args_list)
    assert pkg["signing_script"] == "/opt/mac-signing/sign_pkg_wrapper.sh"
    assert pkg["signing_identity"] == "Developer ID Installer: My Identity"
    assert pkg["build_dmg"] is False
    assert pkg["notarize"] is True
    assert app["signing_script"] == "/opt/mac-signing/sign_mac_wrapper.sh"
    assert app["signing_identity"] == "Developer ID Application: My Identity"
    assert app["build_dmg"] is True
    assert app["notarize"] is True
    assert binary["signing_script"] == "/opt/mac-signing/sign_binary_wrapper.sh"
    assert binary["signing_identity"] == "Developer ID Application: My Identity"
    assert binary["build_dmg"] is False
    assert binary["notarize"] is False
    assert binary["entitlements_ref"] == ""
    for kwargs in (pkg, app, binary):
        assert kwargs["apple_id"] == "dev@example.com"
        assert kwargs["team_id"] == "TEAMID123"
        assert kwargs["app_specific_password"] == "app-pwd"


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ([], "signingOptions.*must be an object"),
        ({"artifactType": "unknown"}, "Unsupported Mac artifactType"),
        ({"artifactType": "app", "buildDmg": "false"}, "buildDmg.*must be a boolean"),
        ({"artifactType": "app", "notarize": True}, "requires buildDmg"),
        ({"artifactType": "pkg", "buildDmg": True}, "buildDmg requires"),
        ({"artifactType": "binary", "buildDmg": True}, "buildDmg requires"),
        ({"artifactType": "binary", "notarize": True}, "notarize is unsupported"),
    ],
)
def test_run_custom_signing_rejects_invalid_options(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, options: object, error: str
) -> None:
    """Reject unsupported signing requests before invoking a remote script."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod", "signingOptions": options}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    component_dir = tmp_path / "prod"
    component_dir.mkdir()
    (component_dir / "has_mac").touch()

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
        pytest.raises(ValueError, match=error),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org", "uid-123", signing_script_base="/opt/mac-signing"
        )
    run_script.assert_not_called()


def test_run_custom_signing_passes_binary_entitlements(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Push binary entitlements and pass their OCI reference to the Mac wrapper."""
    component = {
        "name": "prod",
        "signingOptions": {"artifactType": "binary"},
        "staged": {"files": [{"entitlementsArtifact": "entitlements.plist"}]},
    }
    monkeypatch.setenv("SNAPSHOT_JSON", json.dumps({"components": [component]}))
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    component_dir = tmp_path / "prod"
    component_dir.mkdir()
    (component_dir / "has_mac").touch()
    (component_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")
    (component_dir / "entitlements.plist").write_text("fake-entitlements")

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(
            sign_mac.oras_utils, "oras_push", return_value="sha256:ent123"
        ) as push,
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt/mac-signing",
            origin="my-tenant",
        )
    push.assert_called_once_with(
        "quay.io/org/unsigned/prod:uid-123-entitlements",
        component_dir,
        "entitlements.plist",
        "prod",
    )
    assert run_script.call_args.kwargs["entitlements_ref"] == (
        "quay.io/org/unsigned/prod@sha256:ent123"
    )
    assert run_script.call_args.kwargs["signing_script"] == (
        "/opt/mac-signing/sign_binary_wrapper.sh"
    )


def test_run_custom_signing_validates_all_mac_components_before_signing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject later invalid Mac options before signing and ignore Windows options."""
    components = [
        {"name": "windows", "signingOptions": {"artifactType": "binary"}},
        {"name": "first", "signingOptions": {"artifactType": "app"}},
        {"name": "later", "signingOptions": {"artifactType": "pkg", "buildDmg": True}},
    ]
    monkeypatch.setenv("SNAPSHOT_JSON", json.dumps({"components": components}))
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    for name in ("first", "later"):
        component_dir = tmp_path / name
        component_dir.mkdir()
        (component_dir / "has_mac").touch()

    with (
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
        pytest.raises(
            ValueError, match="buildDmg requires artifactType app for component later"
        ),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org", "uid-123", signing_script_base="/opt/mac-signing"
        )
    run_script.assert_not_called()


def test_run_custom_signing_requires_notarization_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject enabled notarization when a mounted Apple credential is empty."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {
                "components": [
                    {
                        "name": "prod",
                        "signingOptions": {"artifactType": "pkg", "notarize": True},
                    }
                ]
            }
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    (sign_mac.MAC_SIGNING_CREDS_MOUNT / "apple_id").write_text("")
    component_dir = tmp_path / "prod"
    component_dir.mkdir()
    (component_dir / "has_mac").touch()

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
        pytest.raises(ValueError, match="Missing Apple notarization credentials"),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org", "uid-123", signing_script_base="/opt/mac-signing"
        )
    run_script.assert_not_called()


def test_run_custom_signing_without_notarization_skips_apple_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not read Apple credentials when no macOS component requests notarization."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {
                "components": [
                    {"name": "prod", "signingOptions": {"artifactType": "pkg"}},
                ]
            }
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    for credential in ("apple_id", "team_id", "app_specific_password"):
        (sign_mac.MAC_SIGNING_CREDS_MOUNT / credential).unlink()
    component_dir = tmp_path / "prod"
    component_dir.mkdir()
    (component_dir / "has_mac").touch()
    (component_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
    ):
        sign_mac.run_custom_signing(
            "quay.io/org", "uid-123", signing_script_base="/opt/mac-signing"
        )

    kwargs = run_script.call_args.kwargs
    assert kwargs["notarize"] is False
    assert kwargs["apple_id"] == ""
    assert kwargs["team_id"] == ""
    assert kwargs["app_specific_password"] == ""


def test_run_custom_signing_windows_only_skips_apple_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not read Apple credentials when the run stages no macOS content at all."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    for credential in ("apple_id", "team_id", "app_specific_password"):
        (sign_mac.MAC_SIGNING_CREDS_MOUNT / credential).unlink()
    component_dir = tmp_path / "prod"
    component_dir.mkdir()
    # No has_mac flag file: this run stages Windows content only.

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
    ):
        sign_mac.run_custom_signing(
            "quay.io/org", "uid-123", signing_script_base="/opt/mac-signing"
        )

    run_script.assert_not_called()


def test_run_custom_signing_requires_script_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail clearly when a Mac component has no configured script directory."""
    monkeypatch.setenv("SNAPSHOT_JSON", json.dumps({"components": [{"name": "prod"}]}))
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)
    component_dir = tmp_path / "prod"
    component_dir.mkdir()
    (component_dir / "has_mac").touch()

    with (
        mock.patch("shutil.copy2"),
        pytest.raises(ValueError, match="Mac signing script base must be configured"),
    ):
        sign_mac.run_custom_signing("quay.io/org", "uid-123", signing_script_base=None)


def test_run_custom_script_exports_notarization_options(tmp_path: Path) -> None:
    """Export true flags and Apple credentials to the selected Mac wrapper."""
    with mock.patch.object(
        sign_mac.subprocess, "run", return_value=mock.Mock(returncode=0)
    ) as run_command:
        sign_mac._run_custom_script(
            signing_script="/opt/mac-signing/sign_pkg_wrapper.sh",
            signing_args=[],
            ssh_opts=[],
            mac_user="macuser",
            mac_host="host.example.com",
            name="prod",
            origin="tenant",
            commit_sha="abc123",
            component_dir=tmp_path,
            quay_url="quay.io/source",
            dest_quay_url="quay.io/dest",
            quay_user="user",
            quay_pass="password",
            dest_quay_user="dest-user",
            dest_quay_pass="dest-password",
            unsigned_digest="sha256:unsigned",
            pipeline_run_uid="uid-123",
            keychain_password="keychain-password",
            signing_identity="Developer ID Installer: My Identity",
            notarize=True,
            apple_id="dev@example.com",
            team_id="TEAMID123",
            app_specific_password="app-password",
        )

    script = run_command.call_args_list[0].kwargs["input"]
    assert "export CSC_NAME='Developer ID Installer: My Identity'" in script
    assert "export BUILD_DMG=false" in script
    assert "export NOTARIZE=true" in script
    assert "export APPLE_ID=dev@example.com" in script
    assert "export APPLE_TEAM_ID=TEAMID123" in script
    assert "export APPLE_APP_SPECIFIC_PASSWORD=app-password" in script
    assert "exec bash /opt/mac-signing/sign_pkg_wrapper.sh" in script


def test_run_custom_script_with_entitlements_ref(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ENTITLEMENTS_REF env var is set when entitlements artifact is present."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {
                "components": [
                    {
                        "name": "prod",
                        "staged": {"files": [{"entitlementsArtifact": "ent.plist"}]},
                    }
                ]
            }
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")
    (comp_dir / "ent.plist").write_text("fake-entitlements")

    calls: list = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append((list(cmd), kwargs))
        if cmd[0] == "scp" and "signed_digest_" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text("sha256:signed")
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
        mock.patch(
            "release_service_utils.helpers.oras_utils.oras_push", return_value="sha256:ent123"
        ),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            origin="my-tenant",
        )

    ssh_calls = [(c, kw) for c, kw in calls if c[0] == "ssh"]
    assert len(ssh_calls) >= 1
    stdin_script = ssh_calls[0][1].get("input", "")
    assert "ENTITLEMENTS_REF=" in stdin_script
    assert "sha256:ent123" in stdin_script


def test_run_custom_script_happy_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Custom script is invoked via SSH with env vars and digest is SCP'd back."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    signed_digest_content = "sha256:custom-signed"
    calls: list[list[str]] = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append((list(cmd), kwargs))
        if cmd[0] == "scp" and "signed_digest_" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text(signed_digest_content)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            signing_args=["--profile", "internal"],
        )

    assert (comp_dir / "signed_mac_digest.txt").read_text() == signed_digest_content

    ssh_calls = [(c, kw) for c, kw in calls if c[0] == "ssh"]
    assert len(ssh_calls) >= 1
    ssh_cmd, ssh_kwargs = ssh_calls[0]
    assert ssh_cmd[-1] == "-s"
    assert ssh_cmd[-2] == "bash"
    stdin_script = ssh_kwargs.get("input", "")
    assert "export QUAY_USER=" in stdin_script
    assert "export QUAY_PASS=" in stdin_script
    assert "export CSC_KEY_PASSWORD=" in stdin_script
    assert "export CSC_NAME='Developer ID Application: My Identity'" in stdin_script
    assert "export BUILD_DMG=false" in stdin_script
    assert "export NOTARIZE=false" in stdin_script
    assert "export UNSIGNED_REF=" in stdin_script
    assert "export SIGNED_REF=" in stdin_script
    assert "export OUTPUT_DIGEST=" in stdin_script
    assert "/opt/sign_mac_wrapper.sh" in stdin_script
    assert "--profile" in stdin_script
    assert "internal" in stdin_script

    scp_calls = [c for c, _ in calls if c[0] == "scp"]
    assert any("signed_digest_" in " ".join(c) for c in scp_calls)


def test_run_custom_script_ssh_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """RuntimeError is raised when the custom script SSH command fails."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    call_count = 0

    def fake_subprocess_run(cmd, **kwargs):
        nonlocal call_count
        call_count += 1
        if cmd[0] == "ssh" and call_count == 1:
            return mock.Mock(returncode=1)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
    ):
        with pytest.raises(RuntimeError, match="Mac signing failed"):
            sign_mac.run_custom_signing(
                "quay.io/org",
                "uid-123",
                signing_script_base="/opt",
            )


def test_run_custom_script_with_dest_quay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Separate dest quay creds are used for QUAY_DEST_USER/PASS and SIGNED_REF."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {"components": [{"name": "prod", "source": {"git": {"revision": "abc123def456"}}}]}
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    dest_quay = tmp_path / "dest_quay"
    dest_quay.mkdir(exist_ok=True)
    (dest_quay / "my-tenant-prod-username").write_text("dest-user")
    (dest_quay / "my-tenant-prod-password").write_text("dest-pass")
    monkeypatch.setattr(sign_mac, "DEST_QUAY_SECRET_MOUNT", dest_quay)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    calls: list[list[str]] = []

    def fake_subprocess_run(cmd, **kwargs):
        calls.append((list(cmd), kwargs))
        if cmd[0] == "scp" and "signed_digest_" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text("sha256:signed")
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            dest_quay_url="quay.io/internal",
            origin="my-tenant",
        )

    ssh_calls = [(c, kw) for c, kw in calls if c[0] == "ssh"]
    assert len(ssh_calls) >= 1
    ssh_cmd, ssh_kwargs = ssh_calls[0]
    stdin_script = ssh_kwargs.get("input", "")
    assert "QUAY_DEST_USER=dest-user" in stdin_script
    assert "QUAY_DEST_PASS=dest-pass" in stdin_script
    assert "SIGNED_REF=quay.io/internal/my-tenant/prod:" in stdin_script
    assert "UNSIGNED_REF=quay.io/org/unsigned/" in stdin_script


@pytest.mark.parametrize("missing_key", ["username", "password"])
def test_run_custom_script_requires_component_dest_quay_credentials(
    missing_key: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missing component-specific destination credentials raise an error."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    dest_quay = tmp_path / "dest_quay"
    dest_quay.mkdir(exist_ok=True)
    (dest_quay / "my-tenant-prod-username").unlink(missing_ok=True)
    (dest_quay / "my-tenant-prod-password").unlink(missing_ok=True)
    if missing_key == "password":
        (dest_quay / "my-tenant-prod-username").write_text("dest-user")
    else:
        (dest_quay / "my-tenant-prod-password").write_text("dest-pass")
    monkeypatch.setattr(sign_mac, "DEST_QUAY_SECRET_MOUNT", dest_quay)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    with pytest.raises(FileNotFoundError, match="my-tenant-prod-"):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            dest_quay_url="quay.io/internal",
            origin="my-tenant",
        )


def test_run_custom_script_falls_back_to_generic_dest_quay_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Generic destination credentials are used when component credentials are absent."""
    monkeypatch.setenv("SNAPSHOT_JSON", json.dumps({"components": [{"name": "prod"}]}))
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    dest_quay = sign_mac.DEST_QUAY_SECRET_MOUNT
    (dest_quay / "my-tenant-prod-username").unlink()
    (dest_quay / "my-tenant-prod-password").unlink()
    (dest_quay / "username").write_text("legacy-user")
    (dest_quay / "password").write_text("legacy-pass")

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    with (
        mock.patch("shutil.copy2"),
        mock.patch.object(sign_mac, "_run_custom_script") as run_script,
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            origin="my-tenant",
        )

    assert run_script.call_args.kwargs["dest_quay_user"] == "legacy-user"
    assert run_script.call_args.kwargs["dest_quay_pass"] == "legacy-pass"


def test_run_custom_script_does_not_scp_script(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Custom script path does not SCP a script to the remote (it is already there)."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps({"components": [{"name": "prod"}]}),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    check_call_mock = mock.MagicMock()

    def fake_subprocess_run(cmd, **kwargs):
        if cmd[0] == "scp" and "signed_digest_" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text("sha256:signed")
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.check_call", check_call_mock),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
        )

    check_call_mock.assert_not_called()


def test_run_custom_script_scp_failure_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """RuntimeError raised when SCP of signed digest fails."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {"components": [{"name": "prod", "source": {"git": {"revision": "abc123"}}}]}
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    call_count = [0]

    def fake_subprocess_run(cmd, **kwargs):
        call_count[0] += 1
        if cmd[0] == "scp" and "signed_digest_" in " ".join(cmd):
            return mock.Mock(returncode=1)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
        pytest.raises(RuntimeError, match="scp of signed digest"),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            origin="my-tenant",
        )


def test_run_custom_script_cleanup_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Warning logged when remote cleanup of digest file fails."""
    monkeypatch.setenv(
        "SNAPSHOT_JSON",
        json.dumps(
            {"components": [{"name": "prod", "source": {"git": {"revision": "abc123"}}}]}
        ),
    )
    monkeypatch.setattr(sign_mac, "CONTENT_DIR", tmp_path)
    _setup_mounts(tmp_path, monkeypatch)
    _patch_ssh_setup(monkeypatch)

    comp_dir = tmp_path / "prod"
    comp_dir.mkdir()
    (comp_dir / "has_mac").touch()
    (comp_dir / "unsigned_mac_digest.txt").write_text("sha256:unsigned")

    def fake_subprocess_run(cmd, **kwargs):
        if cmd[0] == "scp" and "signed_digest_" in " ".join(cmd):
            (comp_dir / "signed_mac_digest.txt").write_text("sha256:signed")
            return mock.Mock(returncode=0)
        if cmd[0] == "ssh" and "rm -f" in " ".join(cmd):
            return mock.Mock(returncode=1)
        return mock.Mock(returncode=0)

    with (
        mock.patch("shutil.copy2"),
        mock.patch("subprocess.run", side_effect=fake_subprocess_run),
        caplog.at_level("WARNING"),
    ):
        sign_mac.run_custom_signing(
            "quay.io/org",
            "uid-123",
            signing_script_base="/opt",
            origin="my-tenant",
        )

    assert "Remote cleanup" in caplog.text


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------


def test_main_success() -> None:
    """main() returns 0 and passes quay URL and pipeline-run-uid to run()."""
    with mock.patch.object(sign_mac, "run") as mock_run:
        rc = sign_mac.main(
            ["sign_mac.py", "--quay-url", "quay.io/org", "--pipeline-run-uid", "uid"]
        )
    assert rc == 0
    mock_run.assert_called_once_with("quay.io/org", "uid")


def test_main_exception_returns_error() -> None:
    """main() returns 1 when run() raises an exception."""
    with mock.patch.object(sign_mac, "run", side_effect=RuntimeError("ssh down")):
        rc = sign_mac.main(
            ["sign_mac.py", "--quay-url", "quay.io/org", "--pipeline-run-uid", "uid"]
        )
    assert rc == 1
