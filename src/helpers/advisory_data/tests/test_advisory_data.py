"""Tests for `advisory_data`."""

from __future__ import annotations

import base64
import gzip
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

from packageurl import PackageURL
from release_service_utils.helpers.advisory_data import advisory_data

import pytest
import yaml


def _gzip_b64(obj: object) -> str:
    raw = json.dumps(obj).encode("utf-8")
    gz = gzip.compress(raw)
    return base64.standard_b64encode(gz).decode("ascii")


def test_advisory_secret_name_stage() -> None:
    """Return the stage secret name for the 'stage' environment."""
    assert advisory_data.advisory_secret_name("stage") == advisory_data.ADVISORY_SECRET_STAGE


def test_advisory_secret_name_e2e() -> None:
    """Return the e2e secret name for the 'e2e' environment."""
    assert advisory_data.advisory_secret_name("e2e") == advisory_data.ADVISORY_SECRET_E2E


def test_advisory_secret_name_production() -> None:
    """Return the prod secret name for the 'production' environment."""
    assert (
        advisory_data.advisory_secret_name("production") == advisory_data.ADVISORY_SECRET_PROD
    )


def test_spec_content_json_pointer_image() -> None:
    """Map `image` content type to `.content.images`."""
    assert advisory_data.spec_content_json_pointer("image") == ".content.images"


def test_spec_content_json_pointer_artifacts() -> None:
    """Map artifact content types to `.content.artifacts`."""
    for t in ("binary", "generic", "rpm", "disk-image"):
        assert advisory_data.spec_content_json_pointer(t) == ".content.artifacts"


def test_spec_content_json_pointer_rejects_unknown() -> None:
    """Reject unsupported content types."""
    with pytest.raises(ValueError, match="Unsupported"):
        advisory_data.spec_content_json_pointer("unknown-type")


def test_advisory_url_prefix_stage() -> None:
    """Use the stage portal URL for the rhtap-release repo."""
    assert (
        advisory_data.advisory_url_prefix("https://gitlab.com/foo/rhtap-release/bar.git")
        == "https://access.stage.redhat.com/errata"
    )


def test_advisory_url_prefix_prod() -> None:
    """Use the production portal URL for other repos."""
    assert (
        advisory_data.advisory_url_prefix("https://gitlab.com/org/repo.git")
        == "https://access.redhat.com/errata"
    )


def test_decode_advisory_param_roundtrip() -> None:
    """Round-trip advisory JSON through base64 gzip encoding."""
    data = {"type": "RHSA", "live_id": None, "content": {"images": []}}
    out = advisory_data.decode_advisory_param(_gzip_b64(data))
    assert out == data


def test_decode_advisory_param_rejects_non_object() -> None:
    """A gzip+base64 JSON array is rejected."""
    with pytest.raises(ValueError, match="must be an object"):
        advisory_data.decode_advisory_param(_gzip_b64([1, 2]))


def test_content_array_from_decoded() -> None:
    """Read content arrays from decoded advisory JSON."""
    d = {"content": {"images": [{"x": 1}]}}
    assert advisory_data.content_array_from_decoded(d, ".content.images") == [{"x": 1}]
    assert advisory_data.content_array_from_decoded({}, ".content.images") == []


def test_set_decoded_content_array() -> None:
    """Write a content array back into decoded advisory JSON."""
    d: dict = {"type": "RHSA"}
    advisory_data.set_decoded_content_array(d, ".content.images", [{"a": 1}])
    assert d["content"]["images"] == [{"a": 1}]


def test_load_advisory_yaml_roundtrip(tmp_path: Path) -> None:
    """Load advisory YAML and read metadata, spec, and content paths."""
    p = tmp_path / "a.yaml"
    p.write_text(
        "metadata:\n  name: '2024:1'\nspec:\n  type: RHSA\n  content:\n" "    images: []\n",
        encoding="utf-8",
    )
    doc = advisory_data.load_advisory_yaml(p)
    assert advisory_data.get_advisory_metadata_name(doc) == "2024:1"
    assert advisory_data.get_advisory_spec_type(doc) == "RHSA"
    assert advisory_data.spec_content_array_from_advisory_yaml(doc, ".content.images") == []


def test_template_context_merge_order() -> None:
    """Let `tmpl_data` override duplicate top-level template keys."""
    base = {"advisory": {"spec": {"k": 1}}}
    out = advisory_data.template_context_merge(base, "n", "d")
    assert out["advisory_name"] == "n"
    assert out["advisory_ship_date"] == "d"
    assert out["advisory"]["spec"]["k"] == 1


def test_json_dict_to_yaml_text_roundtrip() -> None:
    """Serialize advisory dicts to readable multi-line YAML."""
    document = {"spec": {"type": "RHSA", "content": {"images": [{"tags": ["a"]}]}}}
    yml = advisory_data.json_dict_to_yaml_text(document)
    assert "RHSA" in yml
    assert "tags:" in yml


@pytest.mark.parametrize("version", ["9.9", "1", "3.20", "4.5", "0.1", "1.0.1"])
def test_json_dict_to_yaml_text_quotes_numeric_strings(version: str) -> None:
    """Numeric looking strings use double quotes."""
    lines = {
        line.strip()
        for line in advisory_data.json_dict_to_yaml_text(
            {"product_version": version}
        ).splitlines()
    }
    assert f'product_version: "{version}"' in lines
    assert f"product_version: '{version}'" not in lines


def test_json_dict_to_yaml_text_int_bool_unaffected() -> None:
    """int/bool fields are written as is and not quoted as strings."""
    lines = {
        line.strip()
        for line in advisory_data.json_dict_to_yaml_text(
            {"product_id": 479, "skip_customer_notifications": False}
        ).splitlines()
    }
    assert "product_id: 479" in lines
    assert "skip_customer_notifications: false" in lines


def test_list_existing_advisory_files_order(tmp_path: Path) -> None:
    """List advisory subdirs with newest leaf mtime first."""
    base = tmp_path / "t"
    d_old = base / "2024" / "0001"
    d_new = base / "2025" / "0002"
    d_old.mkdir(parents=True)
    d_new.mkdir(parents=True)
    (d_old / "advisory.yaml").touch()
    (d_new / "advisory.yaml").touch()
    t_old = time.time() - 100
    t_new = time.time()
    os.utime(d_old, (t_old, t_old))
    os.utime(d_new, (t_new, t_new))
    rel = advisory_data.list_existing_advisory_files(base)
    assert rel == [d_new / "advisory.yaml", d_old / "advisory.yaml"]


def test_list_existing_advisory_files_missing(tmp_path: Path) -> None:
    """Return an empty list when the advisory base path is absent."""
    assert advisory_data.list_existing_advisory_files(tmp_path / "nope") == []


def test_filter_content_by_existing_image(tmp_path: Path) -> None:
    """Drop image rows that already exist in the existing content file."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    content.write_text(
        json.dumps(
            [
                {
                    "containerImage": "q.io/i@sha256:a",
                    "tags": ["t1"],
                    "repository": "r1",
                }
            ]
        ),
        encoding="utf-8",
    )
    existing.write_text(
        json.dumps(
            [
                {
                    "containerImage": "q.io/i@sha256:a",
                    "tags": ["t1"],
                    "repository": "r1",
                }
            ]
        ),
        encoding="utf-8",
    )
    out = advisory_data.filter_content_by_existing(
        "image", content, existing, stderr_path=None
    )
    assert json.loads(out) == []


def test_filter_image_keeps_when_no_match(tmp_path: Path) -> None:
    """Keep image rows when no existing row matches."""
    rows = [{"containerImage": "a", "tags": ["1"], "repository": "r"}]
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    content.write_text(json.dumps(rows), encoding="utf-8")
    existing.write_text(
        json.dumps([{"containerImage": "b", "tags": ["1"], "repository": "r"}]),
        encoding="utf-8",
    )
    out = advisory_data.filter_content_by_existing(
        "image", content, existing, stderr_path=None
    )
    assert json.loads(out) == rows


def test_filter_rpm_exact_purl(tmp_path: Path) -> None:
    """Drop rpm rows whose purl exactly matches an existing row."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    p = "pkg:golang/example@1.0"
    content.write_text(json.dumps([{"purl": p}]), encoding="utf-8")
    existing.write_text(json.dumps([{"purl": p}]), encoding="utf-8")
    out = advisory_data.filter_content_by_existing("rpm", content, existing, stderr_path=None)
    assert json.loads(out) == []


@pytest.mark.parametrize("incoming_has_epoch", [False, True])
def test_filter_rpm_rejects_unverified_mixed_epoch(
    tmp_path: Path, incoming_has_epoch: bool
) -> None:
    """Prevent a second advisory when one RPM identity has an unknown epoch."""
    legacy = "pkg:rpm/redhat/bind@9.20.27-0.1.hum1?arch=x86_64&distro=hb&repository_id=repo"
    qualified = (
        "pkg:rpm/redhat/bind@9.20.27-0.1.hum1"
        "?repository_id=repo&epoch=32&distro=hb&arch=x86_64"
    )
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    content.write_text(
        json.dumps([{"purl": qualified if incoming_has_epoch else legacy}]),
        encoding="utf-8",
    )
    existing.write_text(
        json.dumps([{"purl": legacy if incoming_has_epoch else qualified}]),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="with and without epoch"):
        advisory_data.filter_content_by_existing("rpm", content, existing, stderr_path=None)


def test_filter_rpm_keeps_distinct_explicit_epochs(tmp_path: Path) -> None:
    """Allow a new epoch when both advisory identities state their epochs."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    base = "pkg:rpm/redhat/bind@9.20.27-0.1.hum1?arch=x86_64&epoch="
    content.write_text(json.dumps([{"purl": base + "32"}]), encoding="utf-8")
    existing.write_text(json.dumps([{"purl": base + "31"}]), encoding="utf-8")

    out = advisory_data.filter_content_by_existing("rpm", content, existing, stderr_path=None)
    assert json.loads(out) == [{"purl": base + "32"}]


def test_filter_rpm_ignores_non_string_existing_purl(tmp_path: Path) -> None:
    """Keep valid RPMs when older advisory data has a malformed PURL."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    row = {"purl": "pkg:rpm/redhat/new@1-1?arch=x86_64&epoch=2"}
    content.write_text(json.dumps([row]), encoding="utf-8")
    existing.write_text(json.dumps([{"purl": 42}]), encoding="utf-8")

    out = advisory_data.filter_content_by_existing("rpm", content, existing, stderr_path=None)
    assert json.loads(out) == [row]


def test_filter_disk_image_exact_purl(tmp_path: Path) -> None:
    """Drop disk-image rows whose purl exactly matches an existing row."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    p = "pkg:golang/example@1.0"
    content.write_text(json.dumps([{"purl": p}]), encoding="utf-8")
    existing.write_text(json.dumps([{"purl": p}]), encoding="utf-8")
    out = advisory_data.filter_content_by_existing(
        "disk-image", content, existing, stderr_path=None
    )
    assert json.loads(out) == []


def test_filter_generic_strips_checksum_for_match(tmp_path: Path) -> None:
    """Match generic rows after stripping checksum query parameters."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    content.write_text(
        json.dumps([{"purl": "pkg:x?checksum=new123"}]),
        encoding="utf-8",
    )
    existing.write_text(
        json.dumps([{"purl": "pkg:x?checksum=old456"}]),
        encoding="utf-8",
    )
    out = advisory_data.filter_content_by_existing(
        "generic", content, existing, stderr_path=None
    )
    assert json.loads(out) == []


def test_filter_invalid_json_appends_stderr(tmp_path: Path) -> None:
    """Append parse errors to the stderr log and re-raise."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    content.write_text("not-json", encoding="utf-8")
    existing.write_text("[]", encoding="utf-8")
    err = tmp_path / "err.log"
    with pytest.raises(json.JSONDecodeError):
        advisory_data.filter_content_by_existing("image", content, existing, stderr_path=err)
    assert "invalid JSON" in err.read_text(encoding="utf-8")


def test_filter_requires_arrays(tmp_path: Path) -> None:
    """Require both content files to contain JSON arrays."""
    content = tmp_path / "c.json"
    existing = tmp_path / "e.json"
    content.write_text('"x"', encoding="utf-8")
    existing.write_text("[]", encoding="utf-8")
    with pytest.raises(TypeError, match="arrays"):
        advisory_data.filter_content_by_existing("image", content, existing, stderr_path=None)


def test_append_signing_key_to_content() -> None:
    """Set signingKey on every content row."""
    root = {"content": {"images": [{"a": 1}, {"b": 2}]}}
    advisory_data.append_signing_key_to_content(root, ".content.images", "k1")
    for row in root["content"]["images"]:
        assert row["signingKey"] == "k1"


def test_append_signing_key_skips_existing() -> None:
    """Do not overwrite non-empty signingKey values."""
    root = {
        "content": {
            "images": [
                {"signingKey": "existing"},
                {"signingKey": ""},
                {"a": 1},
            ]
        }
    }
    advisory_data.append_signing_key_to_content(root, ".content.images", "k1")
    assert root["content"]["images"][0]["signingKey"] == "existing"
    assert root["content"]["images"][1]["signingKey"] == "k1"
    assert root["content"]["images"][2]["signingKey"] == "k1"


def test_filter_image_skips_non_dict_rows() -> None:
    """Ignore non-dict rows when filtering images."""
    out = advisory_data._helper._filter_image(
        ["x", {"containerImage": "a", "tags": [], "repository": "r"}],
        [],
    )
    assert len(out) == 1


def test_filter_image_skips_non_dict_existing() -> None:
    """Ignore non-dict rows in the existing image list."""
    rows = [{"containerImage": "a", "tags": ["t"], "repository": "r"}]
    out = advisory_data._helper._filter_image(rows, ["bad", {"containerImage": "b"}])
    assert out == rows


def test_filter_rpm_skips_non_dict_and_keeps_unknown_purl() -> None:
    """Keep rows with missing purl and skip invalid existing entries."""
    out = advisory_data._helper._filter_rpm(
        ["x", {"purl": None}, {"purl": "pkg:a"}],
        [{"purl": "pkg:b"}],
    )
    assert out == [{"purl": None}, {"purl": "pkg:a"}]


def test_filter_generic_skips_invalid_rows() -> None:
    """Ignore invalid rows when filtering generic or binary content."""
    out = advisory_data._helper._filter_generic_binary(
        ["x", {"purl": None}, {"purl": "pkg:new"}],
        [{"purl": "pkg:base?checksum=1"}],
    )
    assert len(out) == 1


def test_content_array_from_decoded_none_segment() -> None:
    """Return an empty list when a path segment is null."""
    d = {"content": {"images": None}}
    assert advisory_data.content_array_from_decoded(d, ".content.images") == []


def test_set_decoded_content_array_bad_path() -> None:
    """Reject unsupported content list paths."""
    with pytest.raises(ValueError, match="unsupported"):
        advisory_data.set_decoded_content_array({}, ".bad.path", [])


def test_load_advisory_yaml_empty_document(tmp_path: Path) -> None:
    """Treat an empty YAML file as an empty mapping."""
    p = tmp_path / "empty.yaml"
    p.write_text("", encoding="utf-8")
    assert advisory_data.load_advisory_yaml(p) == {}


def test_load_advisory_yaml_rejects_non_mapping(tmp_path: Path) -> None:
    """Reject YAML documents whose root is not a mapping."""
    p = tmp_path / "list.yaml"
    p.write_text("- a\n", encoding="utf-8")
    with pytest.raises(TypeError, match="mapping"):
        advisory_data.load_advisory_yaml(p)


def test_load_advisory_yaml_uses_c_safe_loader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Parse advisory YAML with CSafeLoader when libyaml is available."""
    p = tmp_path / "a.yaml"
    p.write_text("spec: {}\n", encoding="utf-8")
    captured: dict[str, Any] = {}

    def fake_load(stream: Any, Loader: Any = None) -> dict[str, Any]:
        captured["Loader"] = Loader
        return {"spec": {}}

    monkeypatch.setattr(advisory_data.yaml, "load", fake_load)
    assert advisory_data.load_advisory_yaml(p) == {"spec": {}}
    assert captured["Loader"] is getattr(yaml, "CSafeLoader", yaml.SafeLoader)


def test_spec_content_array_from_advisory_yaml_paths() -> None:
    """Walk spec content paths and return lists or empty results."""
    doc = {"spec": {"content": {"images": [{"i": 1}]}}}
    assert advisory_data.spec_content_array_from_advisory_yaml(doc, ".content.images") == [
        {"i": 1}
    ]
    assert advisory_data.spec_content_array_from_advisory_yaml({}, ".content.images") == []
    bad = {"spec": "not-a-dict"}
    assert advisory_data.spec_content_array_from_advisory_yaml(bad, ".content.images") == []
    assert (
        advisory_data.spec_content_array_from_advisory_yaml(
            {"spec": {"content": []}}, ".content.images"
        )
        == []
    )
    assert (
        advisory_data.spec_content_array_from_advisory_yaml(
            {"spec": {"content": {}}}, ".content.images"
        )
        == []
    )


def test_get_advisory_spec_type_and_name_defaults() -> None:
    """Return empty strings for missing spec type and metadata name."""
    assert advisory_data.get_advisory_spec_type({}) == ""
    assert advisory_data.get_advisory_metadata_name({}) == ""


def test_template_data_for_apply() -> None:
    """Wrap advisory spec data for apply_template."""
    assert advisory_data.template_data_for_apply({"type": "RHSA"}) == {
        "advisory": {"spec": {"type": "RHSA"}}
    }


def test_list_existing_advisory_files_skips_files(tmp_path: Path) -> None:
    """Ignore plain files when listing advisory subdirectories."""
    base = tmp_path / "t"
    (base / "2024").mkdir(parents=True)
    (base / "2024" / "notadir.txt").write_text("x", encoding="utf-8")
    (base / "file.txt").write_text("y", encoding="utf-8")
    assert advisory_data.list_existing_advisory_files(base) == []


def test_encode_advisory_param_round_trips_decode() -> None:
    """Gzip/base64 encoding round-trips through decode_advisory_param."""
    payload = {"type": "RHBA", "content": {"artifacts": []}}
    encoded = advisory_data.encode_advisory_param(payload)
    assert advisory_data.decode_advisory_param(encoded) == payload


def test_first_mapping_content_type_reads_component_rows() -> None:
    """Return the first mapping.components content type."""
    data = {
        "mapping": {
            "components": [
                {"contentType": "generic"},
                {"contentType": "image"},
            ],
        },
    }
    assert advisory_data.first_mapping_content_type(data) == "generic"


def test_first_mapping_content_type_reads_content_gateway_rows() -> None:
    """Prefer contentGateway.contentType over top-level contentType."""
    data = {
        "mapping": {
            "components": [
                {
                    "contentGateway": {"contentType": "binary"},
                    "contentType": "image",
                },
            ],
        },
    }
    assert advisory_data.first_mapping_content_type(data) == "binary"


def test_generate_purl_rpm_includes_all_fields() -> None:
    """Formats an RPM PURL with all fields present."""
    purl = advisory_data.generate_purl_rpm(
        "hello", "1.0", "1.fc38", "x86_64", "hummingbird", "repo-id"
    )
    assert purl == (
        "pkg:rpm/redhat/hello@1.0-1.fc38"
        "?arch=x86_64&distro=hummingbird&repository_id=repo-id"
    )


def test_generate_purl_rpm_omits_empty_distro() -> None:
    """Omits distro when empty."""
    purl = advisory_data.generate_purl_rpm("pkg", "1.0", "1.el9", "x86_64", "", "repo-id")
    assert "distro" not in purl
    assert "repository_id=repo-id" in purl


def test_generate_purl_rpm_omits_empty_repository_id() -> None:
    """Omits repository_id when empty."""
    purl = advisory_data.generate_purl_rpm("pkg", "1.0", "1.el9", "x86_64", "rhel", "")
    assert "repository_id" not in purl
    assert "distro=rhel" in purl


def test_generate_purl_rpm_custom_vendor() -> None:
    """Uses custom vendor when provided."""
    purl = advisory_data.generate_purl_rpm(
        "pkg", "1.0", "1.el9", "x86_64", "rhel", "repo-id", vendor="fedora"
    )
    assert purl.startswith("pkg:rpm/fedora/")


@pytest.mark.parametrize(
    ("name", "version", "epoch"),
    [
        ("bind", "9.20.27", "32"),
        ("bind", "9.20.27", 32),
        ("podman", "5.8.3", "5"),
        ("podman", "5.8.3", 5),
    ],
)
def test_generate_purl_rpm_nonzero_epoch(name: str, version: str, epoch: str | int) -> None:
    """Include nonzero epoch without losing other RPM identity fields."""
    purl = advisory_data.generate_purl_rpm(
        name, version, "0.1.hum1", "x86_64", "hummingbird", "repo-id", epoch=epoch
    )
    assert purl == (
        f"pkg:rpm/redhat/{name}@{version}-0.1.hum1"
        f"?arch=x86_64&epoch={epoch}&distro=hummingbird&repository_id=repo-id"
    )
    parsed = PackageURL.from_string(purl)
    assert parsed.version == f"{version}-0.1.hum1"
    assert parsed.qualifiers == {
        "arch": "x86_64",
        "epoch": str(epoch),
        "distro": "hummingbird",
        "repository_id": "repo-id",
    }


@pytest.mark.parametrize("epoch", [None, "", 0, "0", "00"])
def test_generate_purl_rpm_zero_or_absent_epoch(epoch: str | int | None) -> None:
    """Preserve the legacy PURL exactly for absent or zero epochs."""
    purl = advisory_data.generate_purl_rpm(
        "hello", "1.0", "1.fc38", "x86_64", "hummingbird", "repo-id", epoch=epoch
    )
    assert purl == (
        "pkg:rpm/redhat/hello@1.0-1.fc38"
        "?arch=x86_64&distro=hummingbird&repository_id=repo-id"
    )


@pytest.mark.parametrize("epoch", ["032", " 32 "])
def test_generate_purl_rpm_normalizes_epoch(epoch: str) -> None:
    """Normalize nonzero epochs to a consistent decimal qualifier."""
    purl = advisory_data.generate_purl_rpm(
        "bind", "9.20.27", "0.1.hum1", "x86_64", "", "", epoch=epoch
    )
    assert purl == "pkg:rpm/redhat/bind@9.20.27-0.1.hum1?arch=x86_64&epoch=32"


@pytest.mark.parametrize("epoch", [None, 32])
def test_generate_purl_rpm_preserves_positional_vendor(epoch: int | None) -> None:
    """Keep the seventh positional argument as vendor when epoch is supplied."""
    purl = advisory_data.generate_purl_rpm(
        "bind", "9.20.27", "0.1.hum1", "x86_64", "", "", "fedora", epoch=epoch
    )
    expected = "pkg:rpm/fedora/bind@9.20.27-0.1.hum1?arch=x86_64"
    if epoch:
        expected += "&epoch=32"
    assert purl == expected


@pytest.mark.parametrize("epoch", [-1, "-1", "invalid"])
def test_generate_purl_rpm_rejects_invalid_epoch(epoch: str | int) -> None:
    """Reject epochs that cannot identify an RPM package."""
    with pytest.raises(ValueError):
        advisory_data.generate_purl_rpm(
            "bind", "9.20.27", "0.1.hum1", "x86_64", "", "", epoch=epoch
        )


_RELEASED = "pkg:rpm/redhat/released-rpm@1.0-1.fc44?arch=x86_64"
_BIND_LEGACY = "pkg:rpm/redhat/bind@9.20.27-0.1.hum1?arch=x86_64&distro=hb&repository_id=repo"
_BIND_EPOCH_32 = (
    "pkg:rpm/redhat/bind@9.20.27-0.1.hum1" "?arch=x86_64&epoch=32&distro=hb&repository_id=repo"
)


def test_match_rpm_advisory_purl_exact_epoch_zero() -> None:
    """An epoch-zero candidate matches its exact advisory PURL without a legacy flag."""
    entry = {"purl": _RELEASED, "epoch": "0"}
    match = advisory_data.match_rpm_advisory_purl(entry, {_RELEASED: "a.yaml"})
    assert match == (_RELEASED, False)


def test_match_rpm_advisory_purl_injects_header_epoch() -> None:
    """A legacy candidate PURL matches the advisory identity for its header epoch."""
    entry = {"purl": _BIND_LEGACY, "epoch": "32"}
    match = advisory_data.match_rpm_advisory_purl(entry, {_BIND_EPOCH_32: "a.yaml"})
    assert match == (_BIND_EPOCH_32, False)


def test_match_rpm_advisory_purl_rejects_different_header_epoch() -> None:
    """A different header epoch does not match a qualified advisory PURL."""
    entry = {"purl": _BIND_LEGACY, "epoch": "33"}
    assert advisory_data.match_rpm_advisory_purl(entry, {_BIND_EPOCH_32: "a.yaml"}) is None


def test_match_rpm_advisory_purl_falls_back_to_original() -> None:
    """Match the original PURL when the qualified form is absent."""
    entry = {"purl": _RELEASED, "epoch": "32"}
    match = advisory_data.match_rpm_advisory_purl(entry, {_RELEASED: "a.yaml"})
    assert match == (_RELEASED, True)


def test_match_rpm_advisory_purl_strips_legacy_epoch() -> None:
    """A qualified candidate PURL can match an epoch-less advisory PURL."""
    entry = {"purl": _BIND_EPOCH_32, "epoch": "32"}
    match = advisory_data.match_rpm_advisory_purl(entry, {_BIND_LEGACY: "a.yaml"})
    assert match == (_BIND_LEGACY, True)


def test_match_rpm_advisory_purl_missing_epoch_is_legacy() -> None:
    """A missing candidate epoch on an epoch-less match needs digest verification."""
    entry = {"purl": _RELEASED}
    match = advisory_data.match_rpm_advisory_purl(entry, {_RELEASED: "a.yaml"})
    assert match == (_RELEASED, True)


def test_match_rpm_advisory_purl_skips_blank_purl() -> None:
    """Rows without a usable PURL are treated as unmatched."""
    assert advisory_data.match_rpm_advisory_purl({"purl": ""}, {_RELEASED: "a.yaml"}) is None
    assert advisory_data.match_rpm_advisory_purl({"name": "x"}, {_RELEASED: "a.yaml"}) is None
    assert advisory_data.match_rpm_advisory_purl({"purl": 42}, {_RELEASED: "a.yaml"}) is None


def test_categorize_rpm_entries_partial_and_sorted_advisories() -> None:
    """Split released and new RPMs and sort unique advisory paths."""
    entries = [
        {"name": "released", "purl": _RELEASED, "epoch": "0"},
        {"name": "new", "purl": "pkg:rpm/redhat/new-rpm@2.0-1.fc44?arch=x86_64"},
    ]
    unreleased, in_advisory, files = advisory_data.categorize_rpm_entries(
        entries,
        {_RELEASED: "data/advisories/o/2025/1602/advisory.yaml"},
    )
    assert [row["name"] for row in unreleased] == ["new"]
    assert in_advisory == [
        {"name": "released", "purl": _RELEASED, "epoch": "0", "legacy_advisory_purl": False}
    ]
    assert files == ["data/advisories/o/2025/1602/advisory.yaml"]


@pytest.mark.parametrize(
    ("entries", "match"),
    [
        (["skip-me"], r"entry 0 must be an object, got str"),
        ([{"name": "x"}], r"entry 0 field 'purl' must be a string, got NoneType"),
        ([{"purl": 42}], r"entry 0 field 'purl' must be a string, got int"),
    ],
)
def test_categorize_rpm_entries_rejects_malformed_rows(
    entries: list[object], match: str
) -> None:
    """Non-object rows and non-string purls fail instead of being skipped."""
    with pytest.raises(TypeError, match=match):
        advisory_data.categorize_rpm_entries(entries, {})


def test_categorize_rpm_entries_empty_purl_is_unreleased() -> None:
    """An empty purl string is a valid unmatched row."""
    unreleased, in_advisory, files = advisory_data.categorize_rpm_entries(
        [{"name": "empty", "purl": ""}],
        {},
    )
    assert unreleased == [{"name": "empty", "purl": ""}]
    assert in_advisory == []
    assert files == []


def test_build_purl_to_advisory_map_oldest_wins(tmp_path: Path) -> None:
    """Older advisories overwrite colliding PURLs from newer ones."""
    repo = tmp_path / "repo"
    root = repo / "data" / "advisories" / "origin"
    newer = root / "2025" / "1602"
    older = root / "2025" / "1601"
    newer.mkdir(parents=True)
    older.mkdir(parents=True)
    (newer / "advisory.yaml").write_text(
        "spec:\n  content:\n    artifacts:\n      - purl: pkg:rpm/redhat/a@1-1?arch=x86_64\n",
        encoding="utf-8",
    )
    (older / "advisory.yaml").write_text(
        "spec:\n  content:\n    artifacts:\n"
        "      - purl: pkg:rpm/redhat/a@1-1?arch=x86_64\n"
        "      - purl: pkg:rpm/redhat/b@1-1?arch=x86_64\n"
        "      - not-a-mapping\n"
        "      - {}\n"
        "      - purl:\n",
        encoding="utf-8",
    )
    (root / "2025" / "1599").mkdir(parents=True)
    mapping = advisory_data.build_purl_to_advisory_map(
        repo,
        [newer / "advisory.yaml", older / "advisory.yaml", root / "missing.yaml"],
    )
    assert mapping["pkg:rpm/redhat/a@1-1?arch=x86_64"].endswith("2025/1601/advisory.yaml")
    assert mapping["pkg:rpm/redhat/b@1-1?arch=x86_64"].endswith("2025/1601/advisory.yaml")
    assert len(mapping) == 2


def test_build_purl_to_advisory_map_logs_scan_stats(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Log scanned file count, unique PURLs, and elapsed scan time."""
    repo = tmp_path / "repo"
    root = repo / "data" / "advisories" / "origin"
    newer = root / "2025" / "1602"
    older = root / "2025" / "1601"
    newer.mkdir(parents=True)
    older.mkdir(parents=True)
    (newer / "advisory.yaml").write_text(
        "spec:\n  content:\n    artifacts:\n      - purl: pkg:rpm/redhat/a@1-1?arch=x86_64\n",
        encoding="utf-8",
    )
    (older / "advisory.yaml").write_text(
        "spec:\n  content:\n    artifacts:\n      - purl: pkg:rpm/redhat/b@1-1?arch=x86_64\n",
        encoding="utf-8",
    )
    (root / "2025" / "1599").mkdir(parents=True)
    with caplog.at_level(logging.INFO, logger="release"):
        mapping = advisory_data.build_purl_to_advisory_map(
            repo,
            [newer / "advisory.yaml", older / "advisory.yaml", root / "missing.yaml"],
        )
    assert len(mapping) == 2
    assert "Scanned 2 advisories and found 2 unique purls in" in caplog.text


@pytest.mark.parametrize("legacy", [True, False])
def test_advisory_base_path_missing_tenant(tmp_path: Path, legacy: bool) -> None:
    """Select the repository layout when the requested tenant is new."""
    data = tmp_path / "data"
    (data / ("advisories/other" if legacy else "other")).mkdir(parents=True)
    expected = data / ("advisories/new" if legacy else "new")
    assert advisory_data.advisory_base_path(tmp_path, "new") == expected


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("data/advisories/t/2025/0042/advisory.yaml", True),
        ("data/t/2025/0042.yaml", True),
        ("data/t/2025/10000.yaml", True),
        ("schema/advisory.yaml", False),
        ("data/t/2025/advisory.yaml", False),
        ("data/t/2025/0042.json", False),
        ("data/t/2025/nested/0042.yaml", False),
        ("other/data/t/2025/0042.yaml", False),
    ],
)
def test_is_advisory_path(path: str, expected: bool) -> None:
    """Accept both layouts and ignore unrelated repository files."""
    assert advisory_data.is_advisory_path(path) is expected


@pytest.mark.parametrize("flat", [False, True])
def test_list_existing_advisory_files_order_and_noise(tmp_path: Path, flat: bool) -> None:
    """Order advisory files by the appropriate mtime and skip unrelated files."""
    base = tmp_path / "tenant"
    old = base / ("2025/0001.yaml" if flat else "2025/0001/advisory.yaml")
    new = base / ("2025/0002.yaml" if flat else "2025/0002/advisory.yaml")
    for path in (old, new):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    (base / "2025" / "notes.txt").touch()
    (base / "2025" / "notes.yaml").touch()
    (base / "2025" / "advisory.yaml").touch()
    (base / "unrelated.yaml").touch()
    os.utime(old if flat else old.parent, (100, 100))
    os.utime(new if flat else new.parent, (200, 200))
    assert advisory_data.list_existing_advisory_files(base) == [new, old]
