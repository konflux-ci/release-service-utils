"""File, path, and temporary-file helpers for task scripts."""

from __future__ import annotations

import base64
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import zipfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, BinaryIO


def load_json_dict(path: Path) -> dict[str, Any]:
    """Load a JSON file whose root value must be an object.

    Raise ``FileNotFoundError`` when *path* does not exist or is not a file.
    """
    if not path.is_file():
        raise FileNotFoundError(f"JSON file does not exist: {path}")
    with open(path, encoding="utf-8") as handle:
        try:
            data = json.load(handle)
        except json.JSONDecodeError as e:
            raise json.JSONDecodeError(f"File is not valid JSON: {path}", e.doc, e.pos) from e
    if not isinstance(data, dict):
        msg = f"JSON root must be an object: {path}"
        raise TypeError(msg)
    return data


# 64 KiB reads used by ``read_bounded`` and ``decompress_gzip_bounded``.
_GZIP_READ_CHUNK_SIZE = 64 * 1024
# Uncompressed ZIP-member cap used by wheel SBOM extraction.
MAX_SBOM_UNCOMPRESSED_BYTES = 16 * 1024 * 1024
_ARCHIVE_TYPE = re.compile(r"(gzip compressed data|POSIX tar archive)")


def sha256(path: Path) -> str:
    """Return the hex SHA-256 digest of the file at *path*."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def path_from_env_variable(
    name: str,
    default: str | Path,
) -> Path:
    """Return a filesystem path from an environment variable, or a default.

    The value of name in `os.environ` (if set and not blank after
    `str.strip`) is interpreted as a path; it is not a path to a file whose
    contents you read, and this function does not open or stat paths.

    If the variable is missing or only whitespace, default is returned (a str
    or an existing `Path`).

    Typical use: a Tekton or pod env var that holds a mount directory path, with
    tests setting the same variable to a temp directory. Existence of the path
    is not checked.
    """
    raw = os.environ.get(name)
    if raw is not None and str(raw).strip() != "":
        return Path(str(raw).strip())
    return default if isinstance(default, Path) else Path(default)


def require_single_path_component(value: str) -> str:
    """Return *value* when it is exactly one non-empty path component.

    Reject a blank value, ``.``, ``..``, and any value that contains ``/``.
    Pulp repository names must be one directory directly under the staging
    root, which is the only layout ``pubtools-pulp-wrapper`` pushes.
    """
    if not value.strip() or value in {".", ".."} or "/" in value:
        raise ValueError(f"path must be a single component: {value!r}")
    return value


def resolve_path_under_base(
    base: Path, relative: str | Path, *, allow_symlinks: bool = True
) -> Path:
    """Resolve *relative* under *base* and ensure the result stays inside *base*.

    Rejects absolute paths and ``..`` traversal after resolution. Typical use:
    Tekton passes a path relative to a data directory (e.g. charon env/config files).
    With ``allow_symlinks=False``, treat filenames literally and reject links and ``..``.
    """
    text = str(relative).strip() if allow_symlinks else str(relative)
    if not text:
        raise ValueError(f"path must be relative to {base}: {relative!r}")
    rel = Path(text)
    if rel.is_absolute():
        raise ValueError(f"path must be relative to {base}: {relative!r}")
    root = base.resolve()
    candidate = (root / rel).resolve()
    if not candidate.is_relative_to(root):
        raise ValueError(f"path must stay under {base}: {relative!r}")
    if not allow_symlinks and (not rel.parts or candidate != root / rel):
        raise ValueError(f"path must not contain links or '..': {relative!r}")
    return candidate


def contained_regular_files(root: Path, pattern: str = "*") -> list[Path]:
    """Return regular files under *root* matching *pattern*.

    Rejects symbolic-link entries and any path whose resolved target
    escapes *root* before callers compare, open, or copy the file.
    Non-file matches such as directories are skipped.
    """
    base = root.resolve()
    files: list[Path] = []
    for path in sorted(root.rglob(pattern)):
        if path.is_symlink() or not path.resolve().is_relative_to(base):
            raise ValueError(f"source path must stay under {root}: {path}")
        if path.is_file():
            files.append(path)
    return files


def swap_directory(
    source: Path | None,
    dest: Path,
    *,
    remove: bool = False,
) -> Path | None:
    """Replace *dest* with *source*.

    Moves the previous *dest* aside first. If putting *source* in place
    fails, restore that previous directory. When *remove* is false, the
    caller owns the returned backup and must delete it after a later
    commit step succeeds. When *remove* is true, delete the previous
    *dest* after a successful swap. *source* may be None to remove
    *dest* without putting anything in its place. Rejects a symbolic
    link or non-directory *dest* so replacement cannot follow an in-tree
    link and delete unrelated data.
    """
    if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
        raise ValueError(f"destination must be a directory: {dest}")
    outgoing: Path | None = None
    if dest.exists():
        outgoing = Path(tempfile.mkdtemp(prefix=f".{dest.name}-outgoing-", dir=dest.parent))
        outgoing.rmdir()
        dest.rename(outgoing)
    try:
        if source is not None:
            source.rename(dest)
    except OSError:
        if outgoing is not None and outgoing.exists() and not dest.exists():
            outgoing.rename(dest)
        raise
    if remove:
        if outgoing is not None:
            shutil.rmtree(outgoing, ignore_errors=True)
        return None
    return outgoing


def make_tempfile_path(
    prefix: str,
    data: bytes | None = None,
) -> Path:
    """Create a secure private temp file and return a pathlib.Path to it.

    Uses the standard library `tempfile.mkstemp`, which creates a new file and
    returns a file handle (a safe pattern). We never use the old `mktemp` API
    (unsafe under concurrency; deprecated in Python 3.12). If `data` is given,
    those bytes are written into the new file; otherwise the file is empty. The
    file is closed before returning; the caller is responsible for deleting the
    path when done. `prefix` is the filename prefix in the system temp
    directory, same as the `prefix` argument to `mkstemp`.
    """
    fd, name = tempfile.mkstemp(prefix=prefix)
    try:
        if data is not None:
            os.write(fd, data)
    finally:
        os.close(fd)
    return Path(name)


def encode_json_gzip_b64(value: Any) -> str:
    """Serialize *value* as compact JSON, gzip-compress, and standard-base64 encode."""
    raw = json.dumps(value, separators=(",", ":")).encode("utf-8")
    return base64.standard_b64encode(gzip.compress(raw)).decode("ascii")


def decode_json_gzip_b64(value: str) -> Any:
    """Decode standard-base64 gzip-compressed JSON from `encode_json_gzip_b64`.

    Whitespace, including YAML/MIME line breaks, is ignored so wrapped catalog
    params decode the same way as GNU ``base64 -d``. Other non-base64
    characters are rejected.
    """
    try:
        cleaned = "".join(value.split())
        raw = base64.b64decode(cleaned, validate=True)
        text = gzip.decompress(raw).decode("utf-8")
        return json.loads(text)
    except (OSError, EOFError, ValueError) as e:
        raise ValueError("invalid gzip+base64 JSON payload") from e


def require_zip_member_size(info: zipfile.ZipInfo, *, max_bytes: int) -> None:
    """Reject a ZIP member whose declared uncompressed size exceeds *max_bytes*."""
    if info.file_size > max_bytes:
        raise ValueError(
            f"ZIP member {info.filename!r} exceeds {max_bytes} uncompressed bytes"
        )


def read_bounded(handle: BinaryIO, *, max_bytes: int) -> bytes:
    """Read *handle* in ``_GZIP_READ_CHUNK_SIZE`` chunks.

    Reads at most *max_bytes* of output; raises `ValueError` if the
    size would exceed that limit.
    """
    output = bytearray()
    while True:
        chunk = handle.read(_GZIP_READ_CHUNK_SIZE)
        if not chunk:
            break
        output.extend(chunk)
        if len(output) > max_bytes:
            msg = f"read data exceeds {max_bytes} bytes"
            raise ValueError(msg)
    return bytes(output)


def decompress_gzip_bounded(data: bytes, *, max_bytes: int) -> bytes:
    """Decompress gzip *data* in ``_GZIP_READ_CHUNK_SIZE`` chunks.

    Reads at most *max_bytes* of output; raises `ValueError` if the
    decompressed size would exceed that limit (gzip bomb protection).
    """
    output = bytearray()
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as gz_file:
        while True:
            chunk = gz_file.read(_GZIP_READ_CHUNK_SIZE)
            if not chunk:
                break
            output.extend(chunk)
            if len(output) > max_bytes:
                msg = f"decompressed data exceeds {max_bytes} bytes (possible gzip bomb)"
                raise ValueError(msg)
    return bytes(output)


def is_gzip_or_tar_archive(
    path: Path,
    *,
    file_cmd: Callable[[Sequence[str | Path]], subprocess.CompletedProcess[str]],
) -> bool:
    """Return True when ``file -b`` reports gzip or tar content for *path*."""
    result = file_cmd(["file", "-b", str(path)])
    return _ARCHIVE_TYPE.search(result.stdout) is not None
