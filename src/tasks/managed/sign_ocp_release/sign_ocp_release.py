"""Sign OCP payload claims and explicit client checksum files via generic-signing."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path, PurePosixPath
from typing import Any

from release_service_utils.helpers import file, kubectl, tekton
from release_service_utils.helpers.direct_sign_generic import direct_sign_generic
from release_service_utils.helpers.logger import logger

DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
ARTIFACT = re.compile(r"oci://[^\s=@]+@sha256:[0-9a-f]{64}\Z")
METHODS = {"payloads": "gpgsign", "checksums": "detachsign"}
CLIENT_TYPES = {"ocp", "ocp-dev-preview"}
TEST_KEY = "redhate2etesting"


def _load(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _save(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def _relative(value: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if not value or path.is_absolute() or str(path) != value or ".." in path.parts:
        raise ValueError(f"Expected a normalized relative path: {value!r}")
    return path


def _input_file(root: Path, value: str) -> Path:
    if root.is_symlink():
        raise ValueError(f"Symlinks are not allowed in signing inputs: {root}")
    root = root.resolve()
    path = root
    for part in _relative(value).parts:
        path = path / part
        if path.is_symlink():
            raise ValueError(f"Symlinks are not allowed in signing inputs: {value}")
    if not path.is_file() or not path.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"Missing regular signing input: {value}")
    return path


def configure(data: Path, admission: Path, release: Path, work: Path) -> str:
    """Read managed key policy and the immutable input artifact reference."""
    request = _load(data)["ocpSigning"]
    managed = _load(admission)["spec"]["data"]
    client_type = managed["ocpSigning"]["clientType"]
    if client_type not in CLIENT_TYPES:
        raise ValueError(f"Unsupported managed clientType: {client_type}")
    artifact = request["inputArtifact"]
    if not isinstance(artifact, str) or not ARTIFACT.fullmatch(artifact):
        raise ValueError("ocpSigning.inputArtifact must be a digest-pinned oci:// reference")
    dry_run = request.get("dryRun", False)
    if not isinstance(dry_run, bool):
        raise ValueError("ocpSigning.dryRun must be a JSON boolean")
    author = _load(release).get("status", {}).get("attribution", {}).get("author")
    if not isinstance(author, str) or not author.strip() or author.startswith("system:"):
        raise ValueError("Release.status.attribution.author must identify a human requester")
    config = kubectl.get_configmap(managed["sign"]["configMapName"])["data"]
    key = config.get("SIG_KEY_NAME") or config.get("SIG_KEY_NAMES", "")
    if key != TEST_KEY:
        raise ValueError(f"Only the {TEST_KEY} test key is permitted for this investigation")
    _save(
        work / "config.json",
        {
            "clientType": client_type,
            "dryRun": dry_run,
            "author": author,
            "key": key,
            "kerberos_keytab_secret": config["KERBEROS_KEYTAB_SECRET"],
            "kerberos_keytab": config["KERBEROS_KEYTAB"],
            "kerberos_principal": config["KERBEROS_PRINCIPAL"],
        },
    )
    return artifact


def _repository(pullspec: str) -> str:
    base = pullspec.split("@", 1)[0]
    if "/" not in base or re.search(r"\s", base):
        raise ValueError(f"Invalid payload pullspec: {pullspec}")
    registry, name = base.rsplit("/", 1)
    return f"{registry}/{name.split(':', 1)[0]}"


def read_manifest(pullspec: str, digest: str) -> dict[str, Any]:
    """Check that the claimed image identity resolves to the authorized digest."""
    result = subprocess.run(
        ["skopeo", "inspect", "--raw", f"docker://{pullspec}"],
        capture_output=True,
        check=True,
    )
    if "sha256:" + hashlib.sha256(result.stdout).hexdigest() != digest:
        raise ValueError(f"Registry manifest does not match {digest}")
    return json.loads(result.stdout)


def prepare(inputs: Path, snapshot: Path, work: Path) -> bool:
    """Build isolated signing batches matching promote's explicit input lists."""
    config = _load(work / "config.json")
    infos = _load(_input_file(inputs, "release-infos.json"))
    checksums = _load(_input_file(inputs, "message-digests.json"))
    if not isinstance(infos, dict) or not infos:
        raise ValueError("release-infos.json must contain at least one payload")
    if not isinstance(checksums, list) or any(not isinstance(p, str) for p in checksums):
        raise ValueError("message-digests.json must be an explicit array of checksum paths")
    authorized = {component["containerImage"] for component in _load(snapshot)["components"]}
    plan: dict[str, dict[str, str]] = {"payloads": {}, "checksums": {}}
    versions = {}
    for arch, info in infos.items():
        pullspec, digest = info["image"], info["digest"]
        if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
            raise ValueError(f"Invalid payload digest: {digest}")
        repository = _repository(pullspec)
        if f"{repository}@{digest}" not in authorized:
            raise ValueError(f"Payload is not in the policy-verified Snapshot: {pullspec}")
        versions[arch] = info["metadata"]["version"]
        manifest = read_manifest(pullspec, digest)
        manifests = manifest.get("manifests", [])
        if info.get("manifests", []) != manifests:
            # oc release info can include additional metadata on manifest entries.
            supplied = {
                (m["digest"], json.dumps(m["platform"], sort_keys=True))
                for m in info.get("manifests", [])
            }
            actual = {
                (m["digest"], json.dumps(m["platform"], sort_keys=True)) for m in manifests
            }
            if supplied != actual:
                raise ValueError("Payload manifest list differs from release-infos.json")
        digests = [digest]
        for child in manifests:
            if child["platform"]["os"] != "linux":
                raise ValueError(f"Unsupported payload manifest OS: {child['platform']['os']}")
            digests.append(child["digest"])
        for item in digests:
            if not DIGEST.fullmatch(item):
                raise ValueError(f"Invalid payload manifest digest: {item}")
            name = item.replace(":", "=")
            claim = {
                "critical": {
                    "image": {"docker-manifest-digest": item},
                    "type": "atomic container signature",
                    "identity": {"docker-reference": pullspec},
                },
                "optional": {"creator": "Red Hat OpenShift Signing Authority 0.0.1"},
            }
            destination = work / "payloads" / name
            if destination.exists() and _load(destination) != claim:
                raise ValueError(f"Conflicting payload identities for digest {item}")
            _save(destination, claim)
            plan["payloads"][name] = f"json_digests/{name}/signature-1"
    for index, checksum in enumerate(dict.fromkeys(checksums)):
        parts = _relative(checksum).parts
        if (
            len(parts) != 5
            or parts[0] not in versions
            or parts[1] != "clients"
            or parts[2] != config["clientType"]
            or parts[3] != versions[parts[0]]
            or parts[4] != "sha256sum.txt"
        ):
            raise ValueError(f"Checksum path does not match the promoted release: {checksum}")
        source = _input_file(inputs, f"to_mirror/openshift-v4/{checksum}")
        # Unique names preserve identical basenames across architecture directories.
        name = f"{index}-sha256sum.txt"
        target = work / "checksums" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        plan["checksums"][name] = f"message_digests/{checksum}.gpg"
    _save(work / "plan.json", plan)
    return bool(plan["checksums"])


def submit(work: Path) -> None:
    """Submit the two signing batches sequentially and record their output references."""
    config, plan = _load(work / "config.json"), _load(work / "plan.json")
    for kind, method in METHODS.items():
        reference = ""
        if plan[kind] and not config["dryRun"]:
            request = direct_sign_generic.SigningRequest(
                source_data_artifact=(work / f"{kind}-input.txt").read_text().strip(),
                keyname=TEST_KEY,
                sign_method=method,
                onbehalfof=config["author"],
                signing_repo=tekton.require_env("SIGNING_REPO"),
                signing_revision=tekton.require_env("SIGNING_REVISION"),
                oci_storage=tekton.require_env("OCI_STORAGE"),
                oras_options=os.environ.get("ORAS_OPTIONS", ""),
                oci_artifact_expires_after=os.environ.get("IMAGE_EXPIRES_AFTER", "1d"),
                trusted_artifacts_debug=os.environ.get("DEBUG", ""),
                ta_task_git_url=tekton.require_env("TASK_GIT_URL"),
                ta_task_git_revision=tekton.require_env("TASK_GIT_REVISION"),
                ca_trust_config_map_name=os.environ.get(
                    "CA_TRUST_CONFIG_MAP_NAME", "trusted-ca"
                ),
                ca_trust_config_map_key=os.environ.get(
                    "CA_TRUST_CONFIG_MAP_KEY", "ca-bundle.crt"
                ),
                kerberos_keytab_secret=config["kerberos_keytab_secret"],
                kerberos_keytab=config["kerberos_keytab"],
                kerberos_principal=config["kerberos_principal"],
                task_id=tekton.require_env("TASKRUN_UID"),
                pipelinerun_uid=tekton.require_env("PIPELINERUN_UID"),
                request_timeout=2400,
            )
            reference = direct_sign_generic.submit(request).get("sourceDataArtifact", "")
            if not ARTIFACT.fullmatch(reference):
                raise ValueError(f"Missing or invalid {kind} signing result artifact")
        Path(tekton.require_env(f"{kind.upper()}_RESULT")).write_text(reference)


def finalize(work: Path, output: Path) -> None:
    """Validate result coverage and collect signatures in promote's directory layout."""
    config, plan = _load(work / "config.json"), _load(work / "plan.json")
    if config["dryRun"]:
        _save(output / "signing-plan.json", {"dryRun": True, "key": config["key"], **plan})
        return
    for kind in METHODS:
        if not plan[kind]:
            continue
        result_dir = work / f"{kind}-signed"
        entries = _load(_input_file(result_dir, "results.json"))["results"]
        if len(entries) != len(plan[kind]) or {e["file"] for e in entries} != set(plan[kind]):
            raise ValueError(f"Incomplete or duplicate {kind} signing results")
        for entry in entries:
            if entry["key"] != config["key"]:
                raise ValueError("Signing result used an unexpected key")
            source = _input_file(result_dir, entry["signature_file"])
            target = output / plan[kind][entry["file"]]
            target.parent.mkdir(parents=True, exist_ok=True)
            content = source.read_bytes()
            if content.startswith(b"-----BEGIN PGP "):
                subprocess.run(
                    ["gpg", "--batch", "--dearmor", "--output", str(target)],
                    input=content,
                    capture_output=True,
                    check=True,
                )
            else:
                target.write_bytes(content)
            if not target.stat().st_size:
                raise ValueError(f"Empty signature for {entry['file']}")
            subprocess.run(
                ["gpg", "--list-packets", str(target)], capture_output=True, check=True
            )
    _save(output / "signing-plan.json", {"dryRun": False, "key": config["key"], **plan})


def main() -> int:
    """Run one stage of the managed OCP signing task."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["configure", "prepare", "submit", "finalize"])
    args = parser.parse_args()
    work = Path(tekton.require_env("SIGNING_WORK_DIR"))
    work.mkdir(parents=True, exist_ok=True)
    data_dir = Path(tekton.require_env("DATA_DIR"))
    if args.action == "configure":
        artifact = configure(
            file.resolve_path_under_base(data_dir, tekton.require_env("DATA_PATH")),
            file.resolve_path_under_base(data_dir, tekton.require_env("ADMISSION_PATH")),
            file.resolve_path_under_base(data_dir, tekton.require_env("RELEASE_PATH")),
            work,
        )
        Path(tekton.require_env("INPUT_ARTIFACT_RESULT")).write_text(artifact)
    elif args.action == "prepare":
        has_checksums = prepare(
            Path(tekton.require_env("INPUT_DIR")),
            file.resolve_path_under_base(data_dir, tekton.require_env("SNAPSHOT_PATH")),
            work,
        )
        config = _load(work / "config.json")
        for name, value in {
            "HAS_CHECKSUMS_RESULT": has_checksums,
            "SIGN_RESULT": not config["dryRun"],
        }.items():
            Path(tekton.require_env(name)).write_text(json.dumps(value))
    elif args.action == "submit":
        submit(work)
    else:
        finalize(work, Path(tekton.require_env("OUTPUT_DIR")))
    logger.info("OCP signing stage %s completed", args.action)
    return 0
