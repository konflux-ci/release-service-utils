"""Helpers for reading Konflux snapshot JSON documents."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from release_service_utils.helpers import disk_image_utils, file


def _is_truthy(value: Any) -> bool:
    """Return True for boolean ``True`` or the case-insensitive string ``"true"``."""
    return value is True or str(value).lower() == "true"


def component_file_sources(component: dict[str, Any]) -> list[str]:
    """Return mapped payload sources in release order, falling back only for disk images."""
    files = component.get("files")
    if not files and disk_image_utils.is_disk_image_component(component):
        files = (component.get("staged") or {}).get("files")
    sources = []
    for entry in files or []:
        source = entry.get("source") if isinstance(entry, dict) else None
        if not isinstance(source, str) or not source:
            raise ValueError(f"Missing files[].source in mapping entry {entry!r}")
        sources.append(source)
    return sources


def first_component(snapshot_path: Path) -> dict[str, Any]:
    """Return fields from the first snapshot `components` entry.

    Keys: `name`, `revision`, `origin_repo` (`source.git.url` without `.git`),
    `container_image`, and `component_count` for the whole snapshot.
    """
    snapshot = file.load_json_dict(snapshot_path)
    components = snapshot.get("components")
    if not isinstance(components, list) or not components:
        msg = f"snapshot has no components: {snapshot_path}"
        raise ValueError(msg)
    first = components[0]
    if not isinstance(first, dict):
        msg = f"snapshot component[0] must be an object: {snapshot_path}"
        raise TypeError(msg)
    source = first.get("source")
    if not isinstance(source, dict):
        msg = f"snapshot component[0].source must be an object: {snapshot_path}"
        raise TypeError(msg)
    git_info = source.get("git")
    if not isinstance(git_info, dict):
        msg = f"snapshot component[0].source.git must be an object: {snapshot_path}"
        raise TypeError(msg)
    revision = str(git_info.get("revision", "")).strip()
    origin_repo = str(git_info.get("url", "")).strip().removesuffix(".git")
    container_image = str(first.get("containerImage", "")).strip()
    return {
        "name": str(first.get("name", "")).strip(),
        "revision": revision,
        "origin_repo": origin_repo,
        "container_image": container_image,
        "component_count": len(components),
    }


def default_push_source_container(data: dict[str, Any]) -> bool:
    """Return the mapping default for `pushSourceContainer`, defaulting to true."""
    mapping = data.get("mapping")
    if not isinstance(mapping, dict):
        return True
    defaults = mapping.get("defaults")
    if not isinstance(defaults, dict):
        return True
    value = defaults.get("pushSourceContainer")
    if value is None:
        return True
    return bool(value)


def component_push_source_container(
    component: dict[str, Any],
    default_push_source_container: bool,
) -> bool:
    """Return the component level pushSourceContainer value."""
    if component.get("pushSourceContainer") is True:
        return True
    if "pushSourceContainer" not in component and default_push_source_container:
        return True
    return False


def component_public(data: dict[str, Any], component: dict[str, Any]) -> bool:
    """Return whether a component should be made public.

    A component is public when its own `public` field is truthy, or when
    `public` is absent and the mapping-level default (`mapping.defaults.public`)
    is true.
    """
    mapping = data.get("mapping")
    default = False
    if isinstance(mapping, dict):
        defaults = mapping.get("defaults")
        if isinstance(defaults, dict):
            default = _is_truthy(defaults.get("public", False))
    return _is_truthy(component.get("public", default))


def component_label_value(component: dict[str, Any], label_name: str) -> str | None:
    """Return the value of label_name from a component's metadata labels."""
    for label in component.get("metadata", {}).get("labels", []) or []:
        if label.get("name") == label_name:
            return label.get("value")
    return None


def strip_component_metadata(snapshot: dict[str, Any]) -> dict[str, Any]:
    """Remove `.metadata` from each component of *snapshot*, in place.

    InternalRequest pipelines don't need component metadata (env_variables,
    labels, etc.), and stripping it avoids "arg list too long" errors when the
    snapshot JSON is passed as an InternalRequest parameter.
    """
    for component in snapshot.get("components", []):
        component.pop("metadata", None)
    return snapshot
