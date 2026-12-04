"""Test OCP promote compatibility and signing service integration contracts."""

from __future__ import annotations

import hashlib
import json
import subprocess
import shutil
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest

from release_service_utils.tasks.managed.sign_ocp_release import sign_ocp_release as signing

REPO = "quay.io/openshift-release-dev/ocp-release"
ARTIFACT = "oci://quay.io/example/artifacts@sha256:" + "a" * 64
CONFIG = {
    "SIG_KEY_NAME": "redhate2etesting",
    "KERBEROS_KEYTAB_SECRET": "stage-keytab",
    "KERBEROS_KEYTAB": "keytab",
    "KERBEROS_PRINCIPAL": "signer@EXAMPLE.COM",
}


def write(path: Path, value: object) -> Path:
    """Write a JSON test input."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))
    return path


@pytest.fixture
def inputs(tmp_path: Path) -> dict:
    """Build single-architecture and legacy multiarch promote inputs."""
    root, work = tmp_path / "input", tmp_path / "work"
    child = {
        "digest": "sha256:" + "b" * 64,
        "platform": {"os": "linux", "architecture": "arm64"},
    }
    raw = {
        "x86_64": json.dumps({"schemaVersion": 2}).encode(),
        "multi": json.dumps({"schemaVersion": 2, "manifests": [child]}).encode(),
    }
    infos = {}
    for arch, content in raw.items():
        version = "4.11.99-multi" if arch == "multi" else "4.11.99"
        infos[arch] = {
            "image": f"{REPO}:{version}-{arch}",
            "digest": "sha256:" + hashlib.sha256(content).hexdigest(),
            "metadata": {"version": version},
        }
        if arch == "multi":
            infos[arch]["manifests"] = [child]
    checksums = [
        f"{arch}/clients/ocp/{info['metadata']['version']}/sha256sum.txt"
        for arch, info in infos.items()
    ]
    for checksum in checksums:
        p = root / "to_mirror/openshift-v4" / checksum
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"1" * 64 + b"  some-file\n")
    # Subarchitecture checksums exist but must not be independently signed.
    nested = (
        root / "to_mirror/openshift-v4/multi/clients/ocp/4.11.99-multi/arm64/sha256sum.txt"
    )
    nested.parent.mkdir(parents=True)
    nested.write_text("subarchitecture checksum")
    write(root / "release-infos.json", infos)
    write(root / "message-digests.json", checksums)
    snapshot = write(
        tmp_path / "snapshot.json",
        {
            "components": [
                {"containerImage": f"{REPO}@{info['digest']}"} for info in infos.values()
            ]
        },
    )
    write(
        work / "config.json",
        {
            "clientType": "ocp",
            "key": "redhate2etesting",
            "author": "human",
            "dryRun": False,
            "kerberos_keytab_secret": "stage-keytab",
            "kerberos_keytab": "keytab",
            "kerberos_principal": "signer@EXAMPLE.COM",
        },
    )
    manifests = {info["digest"]: json.loads(raw[arch]) for arch, info in infos.items()}
    return {
        "root": root,
        "work": work,
        "snapshot": snapshot,
        "infos": infos,
        "checksums": checksums,
        "manifests": manifests,
    }


def prepare(inputs: dict) -> bool:
    """Prepare the fixture while mocking only registry I/O."""
    with patch.object(
        signing, "read_manifest", side_effect=lambda _, d: inputs["manifests"][d]
    ):
        return signing.prepare(inputs["root"], inputs["snapshot"], inputs["work"])


@pytest.mark.parametrize(
    "client,key",
    [("ocp", "redhate2etesting"), ("ocp-dev-preview", "redhate2etesting")],
)
def test_configure_uses_managed_key_policy(tmp_path: Path, client: str, key: str) -> None:
    """Use only the testing key for both OCP client directory layouts."""
    data = write(
        tmp_path / "data.json",
        {"ocpSigning": {"inputArtifact": ARTIFACT, "clientType": "untrusted"}},
    )
    admission = write(
        tmp_path / "admission.json",
        {
            "spec": {
                "data": {
                    "sign": {"configMapName": "managed-signing"},
                    "ocpSigning": {"clientType": client},
                }
            }
        },
    )
    release = write(
        tmp_path / "release.json", {"status": {"attribution": {"author": "human"}}}
    )
    with patch.object(
        signing.kubectl,
        "get_configmap",
        return_value={
            "data": {
                **CONFIG,
                "SIG_KEY_NAME": key,
            }
        },
    ) as cm:
        assert signing.configure(data, admission, release, tmp_path / "work") == ARTIFACT
    cm.assert_called_once_with("managed-signing")
    config = json.loads((tmp_path / "work/config.json").read_text())
    assert config["key"] == key
    assert config["clientType"] == client


@pytest.mark.parametrize(
    "change,match",
    [
        ({"inputArtifact": "oci://example/input:latest"}, "digest-pinned"),
        ({"dryRun": "false"}, "JSON boolean"),
    ],
)
def test_invalid_request_config(tmp_path: Path, change: dict, match: str) -> None:
    """Reject mutable input references and non-boolean dry-run values."""
    data = write(tmp_path / "data.json", {"ocpSigning": {"inputArtifact": ARTIFACT, **change}})
    admission = write(
        tmp_path / "admission.json",
        {
            "spec": {
                "data": {
                    "ocpSigning": {"clientType": "ocp"},
                    "sign": {"configMapName": "managed"},
                }
            }
        },
    )
    with pytest.raises(ValueError, match=match):
        signing.configure(data, admission, tmp_path / "unused", tmp_path / "work")


def test_promote_claims_and_explicit_checksum_list(inputs: dict) -> None:
    """Preserve index, child, identity, master checksum, and legacy version behavior."""
    assert prepare(inputs) is True
    plan = json.loads((inputs["work"] / "plan.json").read_text())
    assert len(plan["payloads"]) == 3
    assert set(plan["checksums"].values()) == {
        f"message_digests/{p}.gpg" for p in inputs["checksums"]
    }
    for info in inputs["infos"].values():
        for digest in [info["digest"], *[m["digest"] for m in info.get("manifests", [])]]:
            name = digest.replace(":", "=")
            claim = json.loads((inputs["work"] / "payloads" / name).read_text())
            assert claim == {
                "critical": {
                    "image": {"docker-manifest-digest": digest},
                    "type": "atomic container signature",
                    "identity": {"docker-reference": info["image"]},
                },
                "optional": {"creator": "Red Hat OpenShift Signing Authority 0.0.1"},
            }
    for source, destination in zip(inputs["checksums"], plan["checksums"]):
        assert (inputs["work"] / "checksums" / destination).read_bytes() == (
            inputs["root"] / "to_mirror/openshift-v4" / source
        ).read_bytes()


@pytest.mark.parametrize("arches", [["x86_64"], ["multi"], ["x86_64", "multi"]])
def test_architecture_selection_and_no_checksums(inputs: dict, arches: list[str]) -> None:
    """Support homogeneous-only, multi-only, and skip-mirror-binaries requests."""
    write(inputs["root"] / "release-infos.json", {a: inputs["infos"][a] for a in arches})
    write(inputs["root"] / "message-digests.json", [])
    assert prepare(inputs) is False


def test_preview_checksum_paths(inputs: dict) -> None:
    """Accept ocp-dev-preview client paths with a managed preview policy."""
    config = json.loads((inputs["work"] / "config.json").read_text())
    write(inputs["work"] / "config.json", {**config, "clientType": "ocp-dev-preview"})
    paths = []
    for old in inputs["checksums"]:
        new = old.replace("/ocp/", "/ocp-dev-preview/")
        target = inputs["root"] / "to_mirror/openshift-v4" / new
        target.parent.mkdir(parents=True)
        target.write_bytes(b"checksum\n")
        paths.append(new)
    write(inputs["root"] / "message-digests.json", paths)
    assert prepare(inputs)


@pytest.mark.parametrize(
    "problem", ["outside-snapshot", "wrong-os", "wrong-index", "conflict"]
)
def test_reject_invalid_payloads(inputs: dict, problem: str) -> None:
    """Reject unauthorized digests, bad platforms, altered indexes, and identity collisions."""
    if problem == "outside-snapshot":
        write(inputs["snapshot"], {"components": []})
    elif problem == "wrong-os":
        child = inputs["infos"]["multi"]["manifests"][0]
        child["platform"]["os"] = "windows"
    elif problem == "wrong-index":
        inputs["infos"]["multi"]["manifests"] = []
    else:
        inputs["infos"]["duplicate"] = {**inputs["infos"]["x86_64"], "image": f"{REPO}:other"}
    write(inputs["root"] / "release-infos.json", inputs["infos"])
    with pytest.raises(ValueError):
        prepare(inputs)


@pytest.mark.parametrize(
    "path",
    [
        "../sha256sum.txt",
        "/tmp/sha256sum.txt",
        "x86_64/clients/ocp/other/sha256sum.txt",
        "multi/clients/ocp/4.11.99-multi/arm64/sha256sum.txt",
    ],
)
def test_reject_unrequested_checksum_paths(inputs: dict, path: str) -> None:
    """Reject traversal, unrelated versions, and extra subarchitecture signatures."""
    write(inputs["root"] / "message-digests.json", [path])
    with pytest.raises(ValueError):
        prepare(inputs)


def test_reject_missing_or_symlinked_checksum(inputs: dict, tmp_path: Path) -> None:
    """Fail on missing files and symlinks rather than signing arbitrary host files."""
    path = inputs["root"] / "to_mirror/openshift-v4" / inputs["checksums"][0]
    path.unlink()
    with pytest.raises(ValueError, match="Missing regular"):
        prepare(inputs)
    path.symlink_to(write(tmp_path / "outside", {}))
    with pytest.raises(ValueError, match="Symlinks"):
        prepare(inputs)


def test_read_manifest_checks_raw_digest() -> None:
    """Authenticate the raw registry bytes before trusting child digests."""
    content = b'{"schemaVersion":2}'
    digest = "sha256:" + hashlib.sha256(content).hexdigest()
    with patch.object(
        signing.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, content)
    ) as inspect:
        identity = f"{REPO}:4.11.99-x86_64"
        assert signing.read_manifest(identity, digest) == {"schemaVersion": 2}
        assert inspect.call_args.args[0][-1] == f"docker://{identity}"
        with pytest.raises(ValueError, match="does not match"):
            signing.read_manifest(identity, "sha256:" + "0" * 64)


def test_submit_both_methods_and_dry_run(
    inputs: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Submit distinct signing methods and suppress all signing calls for dry runs."""
    prepare(inputs)
    env = {
        "SIGNING_REPO": "https://example/signing.git",
        "SIGNING_REVISION": "commit",
        "OCI_STORAGE": "quay.io/example/output",
        "TASK_GIT_URL": "https://example/catalog.git",
        "TASK_GIT_REVISION": "commit",
        "TASKRUN_UID": "task",
        "PIPELINERUN_UID": "pipeline",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    for kind in signing.METHODS:
        (inputs["work"] / f"{kind}-input.txt").write_text(ARTIFACT)
        monkeypatch.setenv(f"{kind.upper()}_RESULT", str(inputs["work"] / f"{kind}-result"))
    with patch.object(
        signing.direct_sign_generic, "submit", return_value={"sourceDataArtifact": ARTIFACT}
    ) as call:
        signing.submit(inputs["work"])
        assert [c.args[0].sign_method for c in call.call_args_list] == [
            "gpgsign",
            "detachsign",
        ]
        assert all(c.args[0].keyname == "redhate2etesting" for c in call.call_args_list)
        config = json.loads((inputs["work"] / "config.json").read_text())
        write(inputs["work"] / "config.json", {**config, "dryRun": True})
        call.reset_mock()
        signing.submit(inputs["work"])
        call.assert_not_called()
    signing.finalize(inputs["work"], inputs["work"] / "output")
    assert (
        json.loads((inputs["work"] / "output/signing-plan.json").read_text())["dryRun"] is True
    )


@pytest.mark.parametrize(
    "key,author,client",
    [
        ("redhatrelease2", "human", "ocp"),
        ("beta2", "human", "ocp-dev-preview"),
        ("redhate2etesting redhate2etestingpq", "human", "ocp"),
        ("redhate2etesting", "system:serviceaccount:tenant:bot", "ocp"),
        ("redhate2etesting", "", "ocp"),
        ("redhate2etesting", "human", "unknown"),
    ],
)
def test_reject_wrong_key_or_missing_human(
    tmp_path: Path, key: str, author: str, client: str
) -> None:
    """Require an appropriate managed key, client type, and human audit attribution."""
    data = write(tmp_path / "data", {"ocpSigning": {"inputArtifact": ARTIFACT}})
    admission = write(
        tmp_path / "rpa",
        {
            "spec": {
                "data": {
                    "sign": {"configMapName": "managed"},
                    "ocpSigning": {"clientType": client},
                }
            }
        },
    )
    release = write(tmp_path / "release", {"status": {"attribution": {"author": author}}})
    with patch.object(
        signing.kubectl,
        "get_configmap",
        return_value={
            "data": {
                **CONFIG,
                "SIG_KEY_NAME": key,
            }
        },
    ):
        with pytest.raises(ValueError):
            signing.configure(data, admission, release, tmp_path / "work")


def test_cli_uses_json_booleans(inputs: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """Write lowercase Tekton booleans and exercise the task's stage dispatch."""
    monkeypatch.setenv("SIGNING_WORK_DIR", str(inputs["work"]))
    monkeypatch.setenv("DATA_DIR", str(inputs["snapshot"].parent))
    monkeypatch.setenv("INPUT_DIR", str(inputs["root"]))
    monkeypatch.setenv("SNAPSHOT_PATH", inputs["snapshot"].name)
    monkeypatch.setenv("HAS_CHECKSUMS_RESULT", str(inputs["work"] / "has-checksums"))
    monkeypatch.setenv("SIGN_RESULT", str(inputs["work"] / "sign"))
    monkeypatch.setattr("sys.argv", ["sign-ocp-release", "prepare"])
    with patch.object(
        signing, "read_manifest", side_effect=lambda _, d: inputs["manifests"][d]
    ):
        assert signing.main() == 0
    assert (inputs["work"] / "has-checksums").read_text() == "true"
    assert (inputs["work"] / "sign").read_text() == "true"
    write(inputs["root"] / "message-digests.json", [])
    config = json.loads((inputs["work"] / "config.json").read_text())
    write(inputs["work"] / "config.json", {**config, "dryRun": True})
    with patch.object(
        signing, "read_manifest", side_effect=lambda _, d: inputs["manifests"][d]
    ):
        assert signing.main() == 0
    assert (inputs["work"] / "has-checksums").read_text() == "false"
    assert (inputs["work"] / "sign").read_text() == "false"
    monkeypatch.setattr("sys.argv", ["sign-ocp-release", "finalize"])
    monkeypatch.setenv("OUTPUT_DIR", str(inputs["work"] / "output"))
    assert signing.main() == 0
    monkeypatch.setattr("sys.argv", ["sign-ocp-release", "submit"])
    with patch.object(signing, "submit") as submit:
        assert signing.main() == 0
        submit.assert_called_once_with(inputs["work"])


def test_empty_or_invalid_input_lists(inputs: dict) -> None:
    """Require an explicit checksum array and at least one payload."""
    write(inputs["root"] / "message-digests.json", "not-an-array")
    with pytest.raises(ValueError, match="explicit array"):
        prepare(inputs)
    write(inputs["root"] / "release-infos.json", {})
    with pytest.raises(ValueError, match="at least one payload"):
        prepare(inputs)


def test_real_gpg_output_compatibility(
    inputs: dict, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify collected attached and detached signatures with a temporary local GPG key."""
    prepare(inputs)
    home = Path(tempfile.mkdtemp(prefix="ocp-gpg-"))
    monkeypatch.setenv("GNUPGHOME", str(home))
    subprocess.run(
        [
            "gpg",
            "--batch",
            "--pinentry-mode",
            "loopback",
            "--passphrase",
            "",
            "--quick-generate-key",
            "OCP signing test <test@example.com>",
            "ed25519",
            "sign",
            "0",
        ],
        capture_output=True,
        check=True,
    )
    plan = json.loads((inputs["work"] / "plan.json").read_text())
    try:
        for kind in signing.METHODS:
            result_dir = inputs["work"] / f"{kind}-signed"
            entries = []
            for index, name in enumerate(plan[kind]):
                target = result_dir / f"signatures/{index}.sig"
                target.parent.mkdir(parents=True, exist_ok=True)
                method = "--sign" if kind == "payloads" else "--detach-sign"
                subprocess.run(
                    [
                        "gpg",
                        "--batch",
                        "--armor",
                        "--output",
                        str(target),
                        method,
                        str(inputs["work"] / kind / name),
                    ],
                    capture_output=True,
                    check=True,
                )
                entries.append(
                    {
                        "file": name,
                        "signature_file": f"signatures/{index}.sig",
                        "key": "redhate2etesting",
                    }
                )
            write(result_dir / "results.json", {"results": entries})
        output = tmp_path / "output"
        signing.finalize(inputs["work"], output)
        for kind in signing.METHODS:
            for name, destination in plan[kind].items():
                signature = output / destination
                original = inputs["work"] / kind / name
                command = ["gpg", "--batch", "--verify", str(signature)]
                if kind == "checksums":
                    command.append(str(original))
                subprocess.run(command, capture_output=True, check=True)
                if kind == "payloads":
                    actual = subprocess.run(
                        ["gpg", "--batch", "--decrypt", str(signature)],
                        capture_output=True,
                        check=True,
                    )
                    assert actual.stdout == original.read_bytes()
        # Neither missing signatures nor a mismatched signing key may be published.
        manifest = inputs["work"] / "payloads-signed/results.json"
        entries = json.loads(manifest.read_text())["results"]
        write(manifest, {"results": entries[:-1]})
        with pytest.raises(ValueError, match="Incomplete"):
            signing.finalize(inputs["work"], tmp_path / "incomplete")
        entries[0]["key"] = "wrong-key"
        write(manifest, {"results": entries})
        with pytest.raises(ValueError, match="unexpected key"):
            signing.finalize(inputs["work"], tmp_path / "wrong-key")
    finally:
        subprocess.run(["gpgconf", "--kill", "gpg-agent"], capture_output=True, check=False)
        shutil.rmtree(home)
