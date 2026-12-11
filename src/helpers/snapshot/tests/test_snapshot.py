"""Tests for `snapshot` helpers."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from release_service_utils.helpers import snapshot


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, True),
        ("true", True),
        ("True", True),
        ("TRUE", True),
        (False, False),
        ("false", False),
        (None, False),
        (1, False),
        ("yes", False),
    ],
)
def test_is_truthy(value: object, expected: bool) -> None:
    """Only boolean `True` or a case-insensitive `"true"` string is truthy."""
    assert snapshot.snapshot._is_truthy(value) is expected


def test_first_component_missing_components(tmp_path: Path) -> None:
    """Reject snapshots with no `components` list."""
    path = tmp_path / "snapshot.json"
    path.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="no components"):
        snapshot.first_component(path)


def test_first_component_invalid_component(tmp_path: Path) -> None:
    """Reject when the first component is not a JSON object."""
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps({"components": ["bad"]}), encoding="utf-8")
    with pytest.raises(TypeError, match="component\\[0\\] must be an object"):
        snapshot.first_component(path)


def test_first_component_invalid_source(tmp_path: Path) -> None:
    """Reject when `component[0].source` is not a JSON object."""
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps({"components": [{}]}), encoding="utf-8")
    with pytest.raises(TypeError, match="source must be an object"):
        snapshot.first_component(path)


def test_first_component_invalid_git(tmp_path: Path) -> None:
    """Reject when `component[0].source.git` is not a JSON object."""
    path = tmp_path / "snapshot.json"
    path.write_text(
        json.dumps({"components": [{"source": {"git": "bad"}}]}),
        encoding="utf-8",
    )
    with pytest.raises(TypeError, match="source.git must be an object"):
        snapshot.first_component(path)


def test_first_component(tmp_path: Path) -> None:
    """Return the component name, revision, origin repo URL, and image."""
    snap = {
        "components": [
            {
                "name": "my-component",
                "containerImage": "quay.io/org/img@sha256:abc",
                "source": {
                    "git": {
                        "revision": "deadbeef" * 5,
                        "url": "https://github.com/org/repo.git",
                    }
                },
            }
        ]
    }
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(snap), encoding="utf-8")
    out = snapshot.first_component(path)
    assert out["name"] == "my-component"
    assert out["revision"] == "deadbeef" * 5
    assert out["origin_repo"] == "https://github.com/org/repo"
    assert "quay.io" in out["container_image"]
    assert out["component_count"] == 1


def test_default_push_source_container_defaults_true() -> None:
    """Default pushSourceContainer to true when mapping defaults are absent."""
    assert snapshot.default_push_source_container({}) is True


def test_default_push_source_container_honors_false() -> None:
    """Respect mapping.defaults.pushSourceContainer when explicitly false."""
    data = {"mapping": {"defaults": {"pushSourceContainer": False}}}
    assert snapshot.default_push_source_container(data) is False


def test_default_push_source_container_null_value_defaults_true() -> None:
    """Default pushSourceContainer to true when the key is absent in defaults."""
    assert snapshot.default_push_source_container(
        {"mapping": {"defaults": {}}},
    )


def test_default_push_source_container_without_defaults_mapping() -> None:
    """Default pushSourceContainer to true when mapping.defaults is missing."""
    assert snapshot.default_push_source_container(
        {"mapping": {"defaults": "not-a-mapping"}},
    )


def test_component_push_source_container_true_and_default_paths() -> None:
    """Enable source container when component or mapping default says so."""
    assert snapshot.component_push_source_container(
        {"pushSourceContainer": True},
        False,
    )
    assert snapshot.component_push_source_container({}, True)


def test_component_push_source_container_explicit_false() -> None:
    """Do not enable source container when component sets false."""
    assert not snapshot.component_push_source_container(
        {"pushSourceContainer": False},
        True,
    )


def test_component_public_own_flag_true() -> None:
    """A component's own public=true takes effect regardless of the default."""
    assert snapshot.component_public({}, {"public": True}) is True
    assert snapshot.component_public({}, {"public": "true"}) is True


def test_component_public_falls_back_to_default() -> None:
    """A component without its own public field falls back to the mapping default."""
    data = {"mapping": {"defaults": {"public": True}}}
    assert snapshot.component_public(data, {}) is True
    assert snapshot.component_public({}, {}) is False


def test_component_public_own_false_overrides_default() -> None:
    """A component's own public=false overrides a true default."""
    data = {"mapping": {"defaults": {"public": True}}}
    assert snapshot.component_public(data, {"public": False}) is False


def test_component_public_without_defaults_mapping() -> None:
    """Default to false when mapping.defaults is missing or invalid."""
    assert snapshot.component_public({"mapping": {"defaults": "not-a-mapping"}}, {}) is False
    assert snapshot.component_public({"mapping": "not-a-mapping"}, {}) is False


def test_component_label_value_returns_matching_label() -> None:
    """Returns the value of the named label."""
    component = {
        "metadata": {
            "labels": [
                {"name": "org.opencontainers.image.created", "value": "2025-01-01T00:00:00Z"},
                {"name": "other", "value": "x"},
            ]
        }
    }
    assert (
        snapshot.component_label_value(component, "org.opencontainers.image.created")
        == "2025-01-01T00:00:00Z"
    )


def test_component_label_value_returns_none_when_label_missing() -> None:
    """Returns None when the label name is not present."""
    component = {"metadata": {"labels": [{"name": "other", "value": "x"}]}}
    assert (
        snapshot.component_label_value(component, "org.opencontainers.image.created") is None
    )


def test_component_label_value_returns_none_when_no_metadata() -> None:
    """Returns None when metadata is absent."""
    assert snapshot.component_label_value({}, "org.opencontainers.image.created") is None


def test_strip_component_metadata_removes_metadata() -> None:
    """Metadata is removed from every component."""
    snap = {
        "components": [
            {"name": "comp1", "metadata": {"env_variables": {"FOO": "BAR"}}},
            {"name": "comp2", "metadata": {"labels": [{"name": "k", "value": "v"}]}},
        ]
    }
    result = snapshot.strip_component_metadata(snap)
    for component in result["components"]:
        assert "metadata" not in component


def test_strip_component_metadata_no_metadata_is_unchanged() -> None:
    """Components without metadata are left as-is."""
    snap = {"components": [{"name": "comp1"}]}
    result = snapshot.strip_component_metadata(snap)
    assert result["components"][0] == {"name": "comp1"}


def test_strip_component_metadata_empty_components() -> None:
    """An empty components list is handled without error."""
    assert snapshot.strip_component_metadata({"components": []}) == {"components": []}


def test_strip_component_metadata_mutates_in_place() -> None:
    """The same snapshot object is returned, mutated in place."""
    snap = {"components": [{"metadata": {"a": 1}}]}
    result = snapshot.strip_component_metadata(snap)
    assert result is snap
