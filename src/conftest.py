"""Shared pytest fixtures."""

from __future__ import annotations

import io
import json
import os
import tarfile
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def isolate_global_git_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep `git config --global` away from the real `~/.gitconfig` during tests."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / ".gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", os.devnull)


@pytest.fixture
def layered_release(monkeypatch: pytest.MonkeyPatch) -> bytes:
    """Serve a UBI-like layered image from skopeo and return the nested archive bytes."""
    from release_service_utils.helpers import skopeo

    payload = io.BytesIO()
    with tarfile.open(fileobj=payload, mode="w:gz") as archive:
        entry = tarfile.TarInfo("inside-the-payload")
        entry.size = 4
        archive.addfile(entry, io.BytesIO(b"data"))
    contents = payload.getvalue()

    def copy(image: str, dest: Path, **kwargs: object) -> None:
        with tarfile.open(dest / "base", "w") as base:
            link = tarfile.TarInfo("bin")
            link.type = tarfile.SYMTYPE
            link.linkname = "usr/bin"
            base.addfile(link)
            base.addfile(tarfile.TarInfo("etc/unrelated"))
        with tarfile.open(dest / "release", "w") as layer:
            entry = tarfile.TarInfo("./releases/e2e-sign-linux-amd64.tar.gz")
            entry.size = len(contents)
            layer.addfile(entry, io.BytesIO(contents))
            layer.addfile(tarfile.TarInfo("unselected-in-the-same-layer"))
        (dest / "manifest.json").write_text(
            json.dumps({"layers": [{"digest": "sha256:base"}, {"digest": "sha256:release"}]})
        )

    monkeypatch.setattr(skopeo, "copy", copy)
    return contents
