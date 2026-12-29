"""Shared helpers for OCI artifact operations using the oras CLI."""

from __future__ import annotations

import json
import logging
import posixpath
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path

from release_service_utils.helpers import file, oci_auth, skopeo, snapshot, subprocess_cmd
from release_service_utils.helpers.redact import redact_secrets
from release_service_utils.helpers.subprocess_cmd import run_cmd

logger = logging.getLogger(__name__)

FLAT_ARTIFACT_CONFIG_MEDIA_TYPE = "application/vnd.oci.empty.v1+json"

# OCI/Docker layer whiteout conventions: a file deleted by a later layer is
# represented by a same-named sibling entry prefixed with ".wh.", and an
# opaque directory marker (deleting everything a lower layer had underneath)
# is named ".wh..wh..opq".
_WHITEOUT_PREFIX = ".wh."
_WHITEOUT_OPAQUE_MARKER = ".wh..wh..opq"


def safe_relative_path(source: str) -> str:
    """Strip a leading slash from *source*, rejecting any ``..`` segment.

    Guards against a staged-file ``source``/``filename`` value escaping its
    intended destination directory (e.g. ``../../etc/passwd``).
    """
    stripped = source.lstrip("/")
    if ".." in stripped.split("/"):
        raise ValueError(f"path must not contain '..' segments: {source!r}")
    return stripped


def _normalize_member_name(name: str) -> str:
    stripped = name.lstrip("/")
    while stripped.startswith("./"):
        stripped = stripped[2:]
    return stripped


def oras_resolve(
    reference: str,
    *,
    auth_ref: str | None = None,
    auth_file: Path | None = None,
    check: bool = True,
) -> str | None:
    """Resolve the digest of an OCI image reference using oras.

    Obtains registry credentials via ``select-oci-auth`` and runs
    ``oras resolve``.

    *auth_ref* overrides the reference passed to ``select-oci-auth`` —
    useful when resolving a tagged reference (``repo:tag``) but the
    auth credentials should be obtained for the bare repository URL.
    Defaults to *reference* when not given.

    *auth_file*, when provided, skips the ``select-oci-auth`` call and
    uses the given path as the ``--registry-config`` file directly.
    This is useful when the caller manages auth files externally (e.g.
    reusing one file across many resolve/copy operations).

    When *check* is ``True`` (the default), ``RuntimeError`` is raised on
    a non-zero exit code.  When ``False``, ``None`` is returned instead,
    which is convenient for "try to resolve, treat failure as not-found"
    callers.
    """
    if auth_file is not None:
        result = run_cmd(
            ["oras", "resolve", "--registry-config", str(auth_file), reference],
            check=False,
        )
    else:
        with oci_auth.auth_file(auth_ref or reference, check=False) as tmp_auth:
            result = run_cmd(
                ["oras", "resolve", "--registry-config", str(tmp_auth), reference],
                check=False,
            )

    if result.returncode != 0:
        if check:
            raise RuntimeError(
                f"oras resolve failed for {reference!r}"
                f" (exit {result.returncode}): {result.stderr.strip()}"
            )
        return None
    digest = result.stdout.strip()
    return digest or None


def safe_extract_archive(tf: tarfile.TarFile, target_dir: Path, archive_name: str) -> None:
    """Extract tar entries while preventing traversal and unsafe links/devices."""
    target_real = target_dir.resolve()
    for member in tf.getmembers():
        member_path = target_dir / member.name
        member_real = member_path.resolve()
        if member_real != target_real and target_real not in member_real.parents:
            raise RuntimeError(f"Archive {archive_name} contains unsafe path: {member.name}")
        if member.issym() or member.islnk() or member.isdev():
            raise RuntimeError(
                f"Archive {archive_name} contains unsupported entry type: {member.name}"
            )
        tf.extract(member, path=str(target_dir), filter="data")


def copy_all_flat_artifact_files(manifest: dict, image_dir: Path, dest: Path) -> None:
    """Copy all blobs from a flat ORAS artifact's layers into *dest*."""
    dest_real = dest.resolve()
    for layer in manifest.get("layers", []):
        title = (layer.get("annotations") or {}).get("org.opencontainers.image.title")
        if not title:
            continue
        digest = layer.get("digest", "")
        if not digest:
            continue
        normalized = _normalize_member_name(title)
        if not normalized or ".." in normalized.split("/"):
            raise RuntimeError(f"ORAS blob has unsafe title: {title}")
        target = (dest / normalized).resolve()
        if dest_real not in target.parents and target != dest_real:
            raise RuntimeError(f"ORAS blob has unsafe title: {title}")
        target.parent.mkdir(parents=True, exist_ok=True)
        blob_path = image_dir / digest.removeprefix("sha256:")
        if blob_path.is_file():
            shutil.copy2(str(blob_path), str(target))


def copy_all_layered_image_files(manifest: dict, image_dir: Path, dest: Path) -> None:
    """Copy all files from a standard container image's tar layers."""
    for layer in manifest.get("layers", []):
        digest = layer.get("digest", "")
        layer_path = image_dir / digest.removeprefix("sha256:")
        if not layer_path.exists():
            continue
        with tarfile.open(str(layer_path)) as tf:
            safe_extract_archive(tf, dest, layer_path.name)


def extract_component_files(component: dict, destination: Path) -> list[str]:
    """Stage the complete signing payload by basename in a new directory.

    Only an unmapped flat artifact may supply its own selection (its titled blobs).
    Reserve detached signature names in the same output namespace as the originals.
    """
    sources = snapshot.component_file_sources(component)
    with tempfile.TemporaryDirectory() as tmp:
        image_dir = Path(tmp)
        skopeo.copy(component["containerImage"], image_dir, authenticated=True, check=True)
        manifest = file.load_json_dict(image_dir / "manifest.json")
        blobs = _flat_artifact_blobs(manifest)
        if not sources:
            if blobs is None:
                raise ValueError("Layered image requires a mapped files[].source selection")
            sources = [str(title) for title in blobs]
            if not sources:
                raise ValueError("No titled payload files in flat artifact")

        targets: dict[Path, Path] = {}
        reserved: set[str] = set()
        for source in sources:
            path = Path(safe_relative_path(source))
            if not path.parts or "\0" in source:
                raise ValueError(f"Expected a mapped file path: {source!r}")
            name = path.name
            signature = f"{name}.sig"
            if name in reserved or signature in reserved:
                raise ValueError(f"Conflicting output name for mapped source {source!r}")
            reserved.update((name, signature))
            targets[path] = destination / name

        destination.mkdir(parents=True)
        if blobs is None:
            _copy_mapped_layers(manifest, image_dir, targets)
        else:
            _copy_mapped_blobs(blobs, image_dir, targets)
        for source, target in targets.items():
            if not target.is_file():
                raise ValueError(f"Missing or non-regular mapped source: /{source}")
        return [target.name for target in targets.values()]


def oras_login(registry: str, username: str, password: str) -> None:
    """Log in to an OCI registry via oras using username/password credentials.

    Credentials are passed via stdin to avoid exposing them in process arguments.
    Raises ``subprocess.CalledProcessError`` if the login fails.
    """
    subprocess.run(
        ["oras", "login", registry, "-u", username, "--password-stdin"],
        input=password,
        text=True,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def oras_pull(
    pull_spec: str,
    download_dir: Path,
    *,
    platform: str | None = None,
    stderr_path: Path | None = None,
) -> None:
    """Pull an OCI artifact into *download_dir* using select-oci-auth and oras.

    When *platform* is given, select that platform from the artifact index.
    """
    with oci_auth.auth_file(str(pull_spec), stderr_path=stderr_path) as auth_path:
        cmd = ["oras", "pull", "--registry-config", str(auth_path)]
        if platform is not None:
            cmd.extend(["--platform", platform])
        cmd.append(str(pull_spec))
        subprocess_cmd.run_cmd(
            cmd,
            cwd=download_dir,
            stderr_path=stderr_path,
            check=True,
            stream_stdout=True,
        )


def extract_disk_image_files(
    pull_spec: str,
    wanted_sources: list[str],
    destination: Path,
    *,
    stderr_path: Path | None = None,
) -> None:
    """Pull *pull_spec* and copy each entry of *wanted_sources* into *destination*.

    Complements ``oras_pull`` for callers that also need to handle disk-image
    references shaped like a normal (potentially multi-layer) container image,
    e.g. a ``docker-build-oci-ta`` test fixture, rather than the flat, single-blob
    OCI artifact ``oras pull`` expects (what ``bootc-image-builder``'s
    ``buildah manifest add --artifact`` produces in production).

    Pulls the manifest+blobs via ``skopeo copy`` and branches on
    ``config.mediaType``:
    - Flat OCI artifacts: files are matched to layers by basename via the
      ``org.opencontainers.image.title`` annotation (equivalent to what
      ``oras pull`` does).
    - Normal layered images: files are extracted from the tar layers by their
      full path, in manifest order, so a later layer's copy of a path wins
      (matching standard union-filesystem layering semantics).

    For each entry in *wanted_sources*, ``destination / entry.lstrip("/")`` is
    created if a match is found; entries not found in the image are silently
    skipped, same as a mismatched ``oras pull`` title -- callers are expected
    to detect and warn/handle missing files themselves.
    """
    stripped_sources = {source: safe_relative_path(source) for source in wanted_sources}

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        with oci_auth.auth_file(str(pull_spec), stderr_path=stderr_path) as auth_path:
            subprocess_cmd.run_cmd(
                [
                    "skopeo",
                    "copy",
                    "--retry-times",
                    "3",
                    "--authfile",
                    str(auth_path),
                    f"docker://{pull_spec}",
                    f"dir:{tmp_dir}",
                ],
                stderr_path=stderr_path,
                check=True,
                stream_stdout=True,
            )

        manifest = json.loads((tmp_dir / "manifest.json").read_text())
        config_media_type = manifest.get("config", {}).get("mediaType", "")

        if config_media_type == FLAT_ARTIFACT_CONFIG_MEDIA_TYPE:
            _copy_flat_artifact_files(manifest, tmp_dir, stripped_sources, destination)
        else:
            _copy_layered_image_files(manifest, tmp_dir, stripped_sources, destination)


def _copy_flat_artifact_files(
    manifest: dict,
    tmp_dir: Path,
    stripped_sources: dict[str, str],
    destination: Path,
) -> None:
    """Copy blobs from a flat OCI artifact's layers, matched by title basename."""
    title_to_blob: dict[str, Path] = {}
    for layer in manifest.get("layers", []):
        title = (layer.get("annotations") or {}).get("org.opencontainers.image.title")
        digest = layer.get("digest", "")
        if title and digest:
            title_to_blob[title] = tmp_dir / digest.removeprefix("sha256:")

    for stripped in stripped_sources.values():
        blob = title_to_blob.get(Path(stripped).name)
        if blob is None or not blob.is_file():
            continue
        dest = destination / stripped
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(blob), str(dest))


def _copy_layered_image_files(
    manifest: dict,
    tmp_dir: Path,
    stripped_sources: dict[str, str],
    destination: Path,
) -> None:
    """Extract wanted paths from a normal layered image's tar layers.

    Iterates layers in manifest order so a later layer's copy of a path
    overwrites an earlier one, and a later layer's whiteout entry
    (``.wh.<name>`` or the ``.wh..wh..opq`` opaque-directory marker) removes
    an earlier layer's already-extracted copy, matching standard OCI/Docker
    union-filesystem layer semantics.
    """
    wanted_paths = set(stripped_sources.values())
    for layer in manifest.get("layers", []):
        layer_file = tmp_dir / layer.get("digest", "").removeprefix("sha256:")
        if not layer_file.exists():
            continue
        with tarfile.open(str(layer_file)) as tf:
            for member in tf.getmembers():
                name = _normalize_member_name(member.name)
                dirname, base = posixpath.split(name)

                if base == _WHITEOUT_OPAQUE_MARKER:
                    prefix = f"{dirname}/" if dirname else ""
                    for wanted in wanted_paths:
                        if wanted == dirname or wanted.startswith(prefix):
                            (destination / wanted).unlink(missing_ok=True)
                    continue

                if base.startswith(_WHITEOUT_PREFIX):
                    deleted_name = base[len(_WHITEOUT_PREFIX) :]
                    deleted = (
                        posixpath.join(dirname, deleted_name) if dirname else deleted_name
                    )
                    if deleted in wanted_paths:
                        (destination / deleted).unlink(missing_ok=True)
                    continue

                if name not in wanted_paths:
                    continue
                if member.issym() or member.islnk():
                    raise RuntimeError(
                        f"Archive contains unsupported link for requested path: {name}"
                    )
                if member.isdev():
                    continue
                _copy_tar_member(tf, member, destination / name)


def _flat_artifact_blobs(manifest: dict) -> dict[Path, list[str]] | None:
    """Index titled blobs in manifest order, or return None for a layered image."""
    if manifest.get("config", {}).get("mediaType") != FLAT_ARTIFACT_CONFIG_MEDIA_TYPE:
        return None
    blobs: dict[Path, list[str]] = {}
    for layer in manifest.get("layers", []):
        title = (layer.get("annotations") or {}).get("org.opencontainers.image.title")
        if title:
            blobs.setdefault(Path(title.lstrip("/")), []).append(layer["digest"])
    return blobs


def _blob_path(image_dir: Path, digest: str) -> Path:
    return file.resolve_path_under_base(
        image_dir, digest.removeprefix("sha256:"), allow_symlinks=False
    )


def _copy_tar_member(archive: tarfile.TarFile, member: tarfile.TarInfo, target: Path) -> None:
    """Stream an already selected tar entry to disk without unpacking its contents."""
    data = archive.extractfile(member)
    if data is not None:
        target.parent.mkdir(parents=True, exist_ok=True)
        with data, target.open("wb") as out:
            shutil.copyfileobj(data, out)


def _copy_mapped_blobs(
    blobs: dict[Path, list[str]], image_dir: Path, targets: dict[Path, Path]
) -> None:
    by_basename: dict[str, list[Path]] = {}
    for title in blobs:
        if ".." not in title.parts:
            by_basename.setdefault(title.name, []).append(title)

    for source, target in targets.items():
        title = source
        if title not in blobs:
            candidates = by_basename.get(source.name, [])
            if not candidates:
                continue
            if len(candidates) != 1:
                raise ValueError(f"Ambiguous ORAS blob title for /{source}")
            title = candidates[0]
            if title.parent != Path(".") and source.parent != Path("."):
                continue  # Two different qualified paths are not a basename-only title.
        if len(blobs[title]) != 1:
            raise ValueError(f"Duplicate ORAS blob title {title} for /{source}")
        blob = _blob_path(image_dir, blobs[title][0])
        if blob.is_file():
            shutil.copyfile(blob, target)


def _copy_mapped_layers(manifest: dict, image_dir: Path, targets: dict[Path, Path]) -> None:
    """Resolve only requested paths, newest layer first, without materializing a rootfs."""
    pending = set(targets)
    chains = {path: (path, *path.parents) for path in pending}
    relevant = {p for chain in chains.values() for p in chain}
    for layer in reversed(manifest.get("layers", [])):
        if not pending:
            break
        with tarfile.open(_blob_path(image_dir, layer["digest"])) as archive:
            entries: dict[Path, tarfile.TarInfo] = {}
            directories: set[Path] = set()
            whiteouts: set[Path] = set()
            for member in archive:
                path = Path(member.name.lstrip("/"))
                if ".." in path.parts:
                    continue
                # An implicit directory also supersedes a lower regular file.
                directories.update(p for p in path.parents if p in pending)
                if path.name == _WHITEOUT_OPAQUE_MARKER:
                    whiteouts.add(path.parent)
                elif path.name.startswith(_WHITEOUT_PREFIX):
                    whiteouts.add(path.parent / path.name[len(_WHITEOUT_PREFIX) :])
                elif path in relevant:
                    entries[path] = member

            # A backwards seek in a compressed layer re-inflates it from the start.
            for source in sorted(
                pending, key=lambda p: entries[p].offset if p in entries else -1
            ):
                member = entries.get(source)
                blocked = source in directories or any(
                    p in entries and not entries[p].isdir() for p in source.parents
                )
                # Whiteouts hide *lower* entries, not adds in this same layer.
                if not blocked and member is None and whiteouts.isdisjoint(chains[source]):
                    continue
                pending.remove(source)
                if not blocked and member is not None and member.isreg():
                    _copy_tar_member(archive, member, targets[source])


def oras_manifest_fetch(
    pullspec: str,
    auth_file: Path,
    *,
    platform: str | None = None,
) -> str:
    """Fetch an OCI manifest and return the raw JSON string.

    Runs ``oras manifest fetch`` with the given auth config.  When
    *platform* is provided (e.g. ``"linux/amd64"``), ``--platform`` is
    passed to select a specific architecture from a manifest list.
    """
    cmd: list[str | Path] = [
        "oras",
        "manifest",
        "fetch",
        "--registry-config",
        str(auth_file),
    ]
    if platform:
        cmd += ["--platform", platform]
    cmd.append(pullspec)
    result = run_cmd(cmd, check=True)
    return result.stdout


def oras_blob_fetch(
    pullspec: str,
    output_path: Path,
    auth_file: Path | None = None,
) -> None:
    """Download a single OCI blob to *output_path* using ``oras blob fetch``.

    When *auth_file* is omitted, credentials are obtained via ``select-oci-auth``
    and the temporary auth file is deleted afterwards.
    """
    cleanup_auth = auth_file is None
    if auth_file is None:
        auth_file = file.make_tempfile_path("oras-auth-")
    try:
        if cleanup_auth:
            auth_out = run_cmd(
                ["select-oci-auth", str(pullspec)],
                check=True,
            ).stdout
            auth_file.write_text(auth_out, encoding="utf-8")
        run_cmd(
            [
                "oras",
                "blob",
                "fetch",
                "--registry-config",
                str(auth_file),
                "--output",
                str(output_path),
                pullspec,
            ],
            check=True,
        )
    finally:
        if cleanup_auth:
            auth_file.unlink(missing_ok=True)


def oras_push(
    tag: str,
    directory: Path,
    subdirectory: str,
    component_name: str,
    *,
    extra_args: list[str] | None = None,
) -> str:
    """Push *subdirectory* inside *directory* to an OCI registry via oras.

    Runs ``oras push --annotation=quay.expires-after=1d <tag> <subdirectory>`` with
    *directory* as the working directory and returns the ``sha256:<hex>`` digest string.

    *extra_args*, when provided, are inserted after ``push`` and before the
    annotation flag (e.g. ``["--registry-config", "/path/to/auth.json"]``).

    Combined stdout/stderr is logged. A failed push is re-raised as
    ``RuntimeError`` whose message is the oras output.

    Raises ``RuntimeError`` if the digest cannot be extracted from the oras output,
    which typically indicates a failed or incomplete push.
    """
    cmd = ["oras", "push"]
    if extra_args:
        cmd.extend(extra_args)
    cmd.extend(["--annotation=quay.expires-after=1d", tag, subdirectory])
    try:
        result = subprocess.check_output(
            cmd,
            cwd=str(directory),
            stderr=subprocess.STDOUT,
            text=True,
        )
    except subprocess.CalledProcessError as exc:
        output = (exc.output or "").strip()
        if output:
            logger.error("%s", redact_secrets(output))
        raise RuntimeError(output or f"oras push exited {exc.returncode}") from exc
    if result.strip():
        logger.info("%s", redact_secrets(result.rstrip()))
    match = re.search(r"Digest:\s+(\S+)", result)
    if not match:
        raise RuntimeError(
            f"Could not extract digest from oras push output for {component_name}:\n{result}"
        )
    return match.group(1)


def archive_stem(name: str) -> str:
    """Strip the ``.tar.gz`` extension to produce a stem suitable for subdirectory names.

    Example::

        >>> archive_stem("oc-mirror-rhel9-linux-amd64.tar.gz")
        'oc-mirror-rhel9-linux-amd64'
    """
    if name.endswith(".tar.gz"):
        return name[: -len(".tar.gz")]
    return Path(name).stem


def oras_cp(
    source: str,
    dest: str,
    *,
    from_auth: Path,
    to_auth: Path,
    recursive: bool = False,
    platform: str = "",
) -> None:
    """Run ``oras cp`` with the specified auth files."""
    cmd: list[str | Path] = ["oras", "cp"]
    if recursive:
        cmd.append("-r")
    cmd.extend(["--from-registry-config", str(from_auth)])
    cmd.extend(["--to-registry-config", str(to_auth)])
    if platform:
        cmd.extend(["--platform", platform])
    cmd.extend([source, dest])
    subprocess_cmd.run_cmd(cmd, check=True)


def os_arch_dir(
    os_name: str, arch: str, *, mac_windows_base: Path, linux_base: Path
) -> Path | None:
    """Return the OS/arch content directory for *os_name* and *arch*, or ``None``.

    For macOS and Windows, the directory sits under *mac_windows_base* (e.g.
    ``component_dir / "unsigned"`` or ``component_dir / "signed"``); for Linux it sits
    under *linux_base* (typically ``component_dir / "linux"``).  Returns ``None`` for
    unrecognised OS names so callers can skip or raise as appropriate.
    """
    if os_name == "darwin":
        return mac_windows_base / "macos" / arch
    if os_name == "linux":
        return linux_base / arch
    if os_name == "windows":
        return mac_windows_base / "windows" / arch
    return None
