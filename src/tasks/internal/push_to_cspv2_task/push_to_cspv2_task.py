"""Fetch a test OCI artifact and compare its layer digest with its SHA256."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path

from release_service_utils.helpers import oci_auth, oras_utils, tekton
from release_service_utils.helpers.logger import logger


def fetch_and_checksum(artifact_ref: str, download_dir: Path) -> tuple[str, str]:
    """Fetch the first manifest layer and return its declared and actual SHA256."""
    with oci_auth.auth_file(artifact_ref) as auth_path:
        manifest_text = oras_utils.oras_manifest_fetch(
            artifact_ref,
            auth_path,
            platform="linux/amd64",
        )
        manifest = json.loads(manifest_text)
        expected_digest = manifest["layers"][0]["digest"]
        expected_checksum = expected_digest.removeprefix("sha256:")

        downloaded_file = download_dir / "layer.tar.gz"
        oras_utils.oras_blob_fetch(
            f"{artifact_ref}@sha256:{expected_checksum}",
            downloaded_file,
            auth_file=auth_path,
        )

    digest = hashlib.sha256()
    with downloaded_file.open("rb") as artifact_file:
        for chunk in iter(lambda: artifact_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return expected_checksum, digest.hexdigest()


def main() -> int:
    """Fetch the artifact, write checksum results, and report logical failures."""
    result_path, expected_path, actual_path = tekton.result_paths_from_env(
        "RESULT_RESULT",
        "RESULT_EXPECTED_CHECKSUM",
        "RESULT_ACTUAL_CHECKSUM",
    )
    artifact_ref = os.environ.get("PARAM_ARTIFACT_REF", "").strip()
    if not artifact_ref:
        logger.error("PARAM_ARTIFACT_REF must be set")
        result_path.write_text("Failed", encoding="utf-8")
        return 0

    try:
        with tempfile.TemporaryDirectory(prefix="cspv2-artifact-") as temp_dir:
            expected_checksum, actual_checksum = fetch_and_checksum(
                artifact_ref,
                Path(temp_dir),
            )

        logger.info("Expected checksum (from manifest): %s", expected_checksum)
        logger.info("Actual checksum (downloaded file): %s", actual_checksum)
        expected_path.write_text(expected_checksum, encoding="utf-8")
        actual_path.write_text(actual_checksum, encoding="utf-8")

        if expected_checksum == actual_checksum:
            result_path.write_text("Success", encoding="utf-8")
        else:
            logger.error("Checksum mismatch between manifest and downloaded file")
            result_path.write_text("Failed", encoding="utf-8")
    except Exception:
        logger.exception("Artifact fetch or checksum verification failed")
        result_path.write_text("Failed", encoding="utf-8")

    return 0
