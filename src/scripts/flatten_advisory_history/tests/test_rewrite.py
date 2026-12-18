"""Rewrite algorithm tests against real git repos."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from release_service_utils.scripts.flatten_advisory_history.flatten_advisory_history import (
    main,
)
from release_service_utils.scripts.flatten_advisory_history.gitops import (
    REF_EXPECTED_MAIN,
    REF_FIRST_SQUASHED_ADD,
    REF_PREVIEW,
    REF_SNAPSHOT,
    CommitInfo,
    FlattenError,
    TreeMismatchError,
    is_ancestor,
    rev_parse,
    run_git,
)
from release_service_utils.scripts.flatten_advisory_history.rewrite import (
    PaperTrailConfig,
    PlannedOp,
    _apply_ops,
    _lookup_iids,
    _verify_rewrite,
    add_run_author_date,
    is_checkpoint_commit,
    newest_checkpoint_sha,
    rewrite_history,
)

from .conftest import GitHarness, linear_history, reset_as_flattened_clone, rewrite_cli

SKIP = PaperTrailConfig(skip_lookup=True)


def _message(repo: Path, ref: str) -> str:
    """Return the raw commit message for *ref*."""
    return run_git(repo, ["log", "-1", "--format=%B", ref]).stdout


def _author_date(repo: Path, ref: str) -> int:
    """Return %at for *ref*."""
    return int(run_git(repo, ["log", "-1", "--format=%at", ref]).stdout.strip())


def _committer_date(repo: Path, ref: str) -> int:
    """Return %ct for *ref*."""
    return int(run_git(repo, ["log", "-1", "--format=%ct", ref]).stdout.strip())


def _parents(repo: Path, ref: str) -> list[str]:
    """Return parent SHAs of *ref*."""
    line = run_git(repo, ["log", "-1", "--format=%P", ref]).stdout.strip()
    return line.split() if line else []


def test_first_flatten_linear_history(harness: GitHarness) -> None:
    """Root, A, A, U, A, A becomes two checkpoints with U reparented."""
    shas = linear_history(harness)
    result = rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=SKIP,
    )
    assert (
        run_git(harness.path, ["diff", shas["head"], result.preview_sha]).stdout.strip() == ""
    )
    assert result.checkpoint_count == 2
    assert result.rewritten_count == 1
    assert result.first_squashed_add == shas["a1"]
    # preview = CP2, ^ = U', ^^ = CP1
    assert _author_date(harness.path, result.preview_sha) == 1000000400
    assert _author_date(harness.path, f"{result.preview_sha}^^") == 1000000100
    update = rev_parse(harness.path, f"{result.preview_sha}^")
    # The update is the rewritten U (not the original SHA).
    assert update != shas["u"]
    assert _committer_date(harness.path, update) == _author_date(harness.path, update)
    assert "Original-Commit:" in _message(harness.path, update)
    assert shas["u"] in _message(harness.path, update)
    assert not is_ancestor(harness.path, shas["a1"], result.preview_sha)
    assert not is_ancestor(harness.path, shas["a2"], result.preview_sha)
    preview_count = int(
        run_git(harness.path, ["rev-list", "--count", result.preview_sha]).stdout
    )
    original_count = int(
        run_git(harness.path, ["rev-list", "--count", "--first-parent", shas["head"]]).stdout
    )
    assert preview_count < original_count
    assert preview_count == 4  # root, cp1, U', cp2


def test_empty_buffer_does_not_create_checkpoint(harness: GitHarness) -> None:
    """Root, CP, U reuses U and does not emit an extra checkpoint."""
    shas = linear_history(harness)
    rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=SKIP,
    )
    preview = rev_parse(harness.path, REF_PREVIEW)
    # Grow: U2 after the flattened tip, then incremental from last checkpoint.
    harness.git("checkout", preview)
    u2 = harness.update_file(
        "data/advisories/pkg-a.yaml",
        "advisory: pkg-a again\n",
        "1000000700",
        "HUM-2 update",
    )
    result = rewrite_history(
        harness.path,
        snapshot_sha=u2,
        start_kept_tip=preview,
        trail=SKIP,
    )
    assert result.checkpoint_count == 0
    assert result.reused_count == 1
    assert result.preview_sha == u2
    assert result.first_squashed_add is None
    missing = run_git(
        harness.path,
        ["show-ref", "--verify", "--quiet", REF_FIRST_SQUASHED_ADD],
        check=False,
    )
    assert missing.returncode != 0


def test_mode_first_refuses_existing_checkpoint(harness: GitHarness) -> None:
    """--mode first with a checkpoint refuses rewrite without creating flatten refs."""
    linear_history(harness)
    assert rewrite_cli(harness.path) == 0
    reset_as_flattened_clone(harness)
    rc = main(
        [
            "--repo",
            str(harness.path),
            "--source-ref",
            "HEAD",
            "--mode",
            "first",
            "rewrite",
            "--skip-mr-lookup",
        ]
    )
    assert rc == 1
    for ref in (
        REF_SNAPSHOT,
        REF_PREVIEW,
        REF_EXPECTED_MAIN,
        REF_FIRST_SQUASHED_ADD,
    ):
        missing = run_git(
            harness.path,
            ["show-ref", "--verify", "--quiet", ref],
            check=False,
        )
        assert missing.returncode != 0, ref


def test_prefix_match_plus_modification_aborts(
    harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """An add-subject commit that modifies a file aborts rewrite."""
    harness.initial_commit()
    harness.commit_files(
        "[Konflux Release] new advisory for pkg",
        {"README.md": "changed\n"},
        "1000000100",
    )
    caplog.set_level("ERROR")
    rc = rewrite_cli(harness.path)
    assert rc == 1
    assert "looks like an advisory add" in caplog.text
    assert "not add-only" in caplog.text


def test_merge_add_not_add_only_aborts(
    harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """A konflux-advisory merge whose diff is not add-only aborts."""
    harness.initial_commit()
    harness.add_advisory("pkg", "1000000100")
    harness.git("checkout", "-b", "konflux-advisory-tenant-deadbeef0001")
    harness.update_file(
        "data/advisories/pkg.yaml",
        "changed\n",
        "1000000200",
        "[Konflux Release] new advisory for pkg",
    )
    harness.git("checkout", "main")
    harness.git(
        "merge",
        "--no-ff",
        "-m",
        "Merge branch 'konflux-advisory-tenant-deadbeef0001' into 'main'",
        "konflux-advisory-tenant-deadbeef0001",
    )
    caplog.set_level("ERROR")
    rc = rewrite_cli(harness.path)
    assert rc == 1
    assert "looks like an advisory add" in caplog.text
    assert "not add-only" in caplog.text


def test_kept_merge_is_single_parent_and_does_not_reconnect(harness: GitHarness) -> None:
    """Docs merge is rewritten single-parent; old add SHAs are not ancestors."""
    harness.initial_commit()
    a1 = harness.add_advisory("pkg-a", "1000000100")
    a2 = harness.add_advisory("pkg-b", "1000000200")
    docs = harness.docs_merge("1000000300")
    result = rewrite_history(
        harness.path,
        snapshot_sha=docs,
        start_kept_tip=None,
        trail=SKIP,
    )
    assert run_git(harness.path, ["diff", docs, result.preview_sha]).stdout.strip() == ""
    assert not is_ancestor(harness.path, a1, result.preview_sha)
    assert not is_ancestor(harness.path, a2, result.preview_sha)
    # Kept merge is the tip; must be single-parent.
    assert len(_parents(harness.path, result.preview_sha)) == 1
    msg = _message(harness.path, result.preview_sha)
    assert msg.count("See merge request") == 1
    assert "Original-Commit:" in msg
    assert docs in msg
    preview_count = int(
        run_git(harness.path, ["rev-list", "--count", result.preview_sha]).stdout
    )
    original = int(run_git(harness.path, ["rev-list", "--count", docs]).stdout)
    assert preview_count < original
    assert preview_count == 3  # root, checkpoint, kept merge


def test_first_checkpoint_parented_on_root(harness: GitHarness) -> None:
    """Initial commit is kept; first checkpoint uses commit-tree -p <root>."""
    shas = linear_history(harness)
    calls: list[list[str]] = []
    real = run_git

    def spy(repo: Path, args: list[str] | tuple[str, ...], **kwargs: object) -> object:
        calls.append(list(args))
        return real(repo, args, **kwargs)

    with patch(
        "release_service_utils.scripts.flatten_advisory_history.gitops.run_git",
        side_effect=spy,
    ):
        result = rewrite_history(
            harness.path,
            snapshot_sha=shas["head"],
            start_kept_tip=None,
            trail=SKIP,
        )
    commit_tree_calls = [c for c in calls if c and c[0] == "commit-tree"]
    assert commit_tree_calls
    for call in commit_tree_calls:
        assert "-p" in call
    first_cp = rev_parse(harness.path, f"{result.preview_sha}^^")
    assert _parents(harness.path, first_cp) == [shas["root"]]


def test_stage_merge_adds_squash_and_docs_merge_no_reconnect(harness: GitHarness) -> None:
    """Consecutive konflux-advisory merges squash; a docs merge does not reconnect."""
    harness.initial_commit()
    inner1, merge1 = harness.merge_add(
        "s1", inner_date="1000000100", merge_date="1000000150", digest="deadbeef0001"
    )
    inner2, merge2 = harness.merge_add(
        "s2", inner_date="1000000200", merge_date="1000000250", digest="deadbeef0002"
    )
    docs = harness.docs_merge("1000000300")
    result = rewrite_history(
        harness.path,
        snapshot_sha=docs,
        start_kept_tip=None,
        trail=SKIP,
    )
    assert run_git(harness.path, ["diff", docs, result.preview_sha]).stdout.strip() == ""
    assert not is_ancestor(harness.path, inner1, result.preview_sha)
    assert not is_ancestor(harness.path, merge1, result.preview_sha)
    assert not is_ancestor(harness.path, inner2, result.preview_sha)
    assert not is_ancestor(harness.path, merge2, result.preview_sha)
    assert result.checkpoint_count == 1
    # min(merge, parent2) for first add in run is min(1000000150, 1000000100)
    checkpoint = rev_parse(harness.path, f"{result.preview_sha}^")
    assert _author_date(harness.path, checkpoint) == 1000000100


def test_type_b_checkpoint_min_is_parent2_not_merge_only() -> None:
    """Type-B dating uses min(merge, parent2)."""
    merge = CommitInfo(
        sha="m" * 40,
        parents=("p" * 40, "q" * 40),
        author_name="Bot",
        author_email="b@e.com",
        author_date=200,
        tree="t" * 40,
        subject="Merge branch 'konflux-advisory-t-deadbeef0001' into 'main'",
        body="",
        name_status=(("A", "f.yaml"),),
    )
    assert add_run_author_date(merge, {"q" * 40: 100}) == 100
    assert add_run_author_date(merge, {"q" * 40: 250}) == 200


def test_octopus_merge_aborts_rewrite(
    harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """An octopus merge aborts rewrite."""
    root = harness.initial_commit()
    harness.git("checkout", "-b", "b1")
    b1 = harness.commit_files("b1", {"one.md": "1\n"}, "1000000100")
    harness.git("checkout", "main")
    harness.git("checkout", "-b", "b2")
    b2 = harness.commit_files("b2", {"two.md": "2\n"}, "1000000200")
    harness.git("checkout", "main")
    tree = harness.git("rev-parse", f"{root}^{{tree}}").stdout.strip()
    octopus = harness.git(
        "commit-tree",
        tree,
        "-p",
        root,
        "-p",
        b1,
        "-p",
        b2,
        input_text="octopus merge\n",
    ).stdout.strip()
    harness.git("reset", "--hard", octopus)
    caplog.set_level("ERROR")
    rc = rewrite_cli(harness.path)
    assert rc == 1
    assert "octopus merge" in caplog.text
    assert octopus[:12] in caplog.text


def test_rewrite_refuses_dirty_worktree(
    harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """A dirty worktree refuses rewrite."""
    linear_history(harness)
    (harness.path / "dirty.txt").write_text("nope\n", encoding="utf-8")
    caplog.set_level("ERROR")
    rc = rewrite_cli(harness.path)
    assert rc == 1
    assert "worktree is dirty" in caplog.text


def test_backup_then_rewrite_does_not_advance_snapshot(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Backup then rewrite after origin/main moved still flattens the backup SHA."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    with patch(
        "release_service_utils.scripts.flatten_advisory_history."
        "flatten_advisory_history.utc_now_stamp",
        return_value="2026-11-20T140530Z",
    ):
        assert main(["--repo", str(harness.path), "backup"]) == 0
    snapshot = rev_parse(harness.path, REF_SNAPSHOT)
    harness.add_advisory("later", "1000000900")
    harness.git("push", "origin", "main")
    assert rewrite_cli(harness.path) == 0
    assert rev_parse(harness.path, REF_SNAPSHOT) == snapshot
    preview = rev_parse(harness.path, REF_PREVIEW)
    assert run_git(harness.path, ["diff", snapshot, preview]).stdout.strip() == ""
    later_tree = run_git(harness.path, ["rev-parse", "HEAD^{tree}"]).stdout.strip()
    preview_tree = run_git(harness.path, ["rev-parse", f"{preview}^{{tree}}"]).stdout.strip()
    assert later_tree != preview_tree


def test_rewrite_without_snapshot_sets_it_from_source_ref(harness: GitHarness) -> None:
    """Rewrite with no snapshot sets it from --source-ref."""
    linear_history(harness)
    assert rewrite_cli(harness.path) == 0
    assert rev_parse(harness.path, REF_SNAPSHOT) == harness.sha()


def test_rewrite_writes_first_squashed_add(harness: GitHarness) -> None:
    """Rewrite points first-squashed-add at the first flushed add."""
    shas = linear_history(harness)
    rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=SKIP,
    )
    assert rev_parse(harness.path, REF_FIRST_SQUASHED_ADD) == shas["a1"]


@patch(
    "release_service_utils.scripts.flatten_advisory_history.gitlabops."
    "lookup_merge_requests_for_shas"
)
def test_per_sha_lookup_on_rewritten_non_add(mock_lookup: object, harness: GitHarness) -> None:
    """Per-SHA GET is called once per rewritten non-add, not a bulk MR list."""
    shas = linear_history(harness)
    mock_lookup.return_value = {  # type: ignore[attr-defined]
        shas["u"]: [{"iid": 42, "target_branch": "main"}]
    }
    trail = PaperTrailConfig(
        skip_lookup=False,
        host="https://gitlab.example.com",
        token="tok",
        project_id=1,
        project_path="releng/advisories",
    )
    result = rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=trail,
    )
    mock_lookup.assert_called_once()  # type: ignore[attr-defined]
    called_shas = list(mock_lookup.call_args.kwargs["shas"])  # type: ignore[attr-defined]
    assert called_shas == [shas["u"]]
    update = rev_parse(harness.path, f"{result.preview_sha}^")
    msg = _message(harness.path, update)
    assert "See merge request releng/advisories!42" in msg
    assert f"Original-Commit: {shas['u']}" in msg


@patch(
    "release_service_utils.scripts.flatten_advisory_history.gitlabops."
    "lookup_merge_requests_for_shas"
)
def test_missing_mr_warns_and_does_not_abort(
    mock_lookup: object, harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """Empty API result warns, writes Original-Commit only, and does not abort."""
    shas = linear_history(harness)
    mock_lookup.return_value = {shas["u"]: []}  # type: ignore[attr-defined]
    trail = PaperTrailConfig(
        skip_lookup=False,
        host="https://gitlab.example.com",
        token="tok",
        project_id=1,
        project_path="releng/advisories",
    )
    caplog.set_level("WARNING")
    result = rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=trail,
    )
    update = rev_parse(harness.path, f"{result.preview_sha}^")
    msg = _message(harness.path, update)
    assert "See merge request" not in msg
    assert f"Original-Commit: {shas['u']}" in msg
    assert result.missing_mr_shas == (shas["u"],)
    assert "no GitLab merge request" in caplog.text
    assert shas["u"] in caplog.text


@patch(
    "release_service_utils.scripts.flatten_advisory_history.gitlabops."
    "lookup_merge_requests_for_shas"
)
def test_skip_mr_lookup_never_calls_gitlab(mock_lookup: object, harness: GitHarness) -> None:
    """--skip-mr-lookup never calls GitLab."""
    shas = linear_history(harness)
    rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=SKIP,
    )
    mock_lookup.assert_not_called()  # type: ignore[attr-defined]


def test_incremental_reuses_update_after_checkpoint(harness: GitHarness) -> None:
    """Incremental: existing checkpoint SHA unchanged; update after CP keeps SHA."""
    shas = linear_history(harness)
    first = rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=SKIP,
    )
    checkpoint = first.preview_sha
    harness.git("checkout", checkpoint)
    u2 = harness.update_file(
        "data/advisories/pkg-d.yaml",
        "advisory: pkg-d updated\n",
        "1000000800",
        "HUM-3",
    )
    a5 = harness.add_advisory("pkg-e", "1000000900")
    second = rewrite_history(
        harness.path,
        snapshot_sha=a5,
        start_kept_tip=checkpoint,
        trail=SKIP,
    )
    assert is_ancestor(harness.path, checkpoint, second.preview_sha)
    assert is_ancestor(harness.path, u2, second.preview_sha)
    assert second.reused_count == 1
    assert second.checkpoint_count == 1
    assert not is_ancestor(harness.path, a5, second.preview_sha)


def test_walk_is_one_log_and_optional_batch(harness: GitHarness) -> None:
    """First-flatten walk is one git log plus a date batch only for type-B."""
    shas = linear_history(harness)
    calls: list[list[str]] = []
    real = run_git
    real_ancestor = is_ancestor
    ancestor_calls: list[tuple[str, str]] = []

    def spy(repo: Path, args: list[str] | tuple[str, ...], **kwargs: object) -> object:
        calls.append(list(args))
        return real(repo, args, **kwargs)

    def ancestor_spy(repo: Path, maybe_ancestor: str, ref: str) -> bool:
        ancestor_calls.append((maybe_ancestor, ref))
        return real_ancestor(repo, maybe_ancestor, ref)

    with (
        patch(
            "release_service_utils.scripts.flatten_advisory_history.gitops.run_git",
            side_effect=spy,
        ),
        patch(
            "release_service_utils.scripts.flatten_advisory_history.gitops.is_ancestor",
            side_effect=ancestor_spy,
        ),
    ):
        result = rewrite_history(
            harness.path,
            snapshot_sha=shas["head"],
            start_kept_tip=None,
            trail=SKIP,
        )
    logs = [
        c for c in calls if c[:1] == ["log"] and "--name-status" in c and "--first-parent" in c
    ]
    date_batches = [c for c in calls if c[:1] == ["log"] and "--no-walk=sorted" in c]
    commit_trees = [c for c in calls if c[:1] == ["commit-tree"]]
    assert len(logs) == 1
    assert len(date_batches) == 0  # no type-B merges in this fixture
    # checkpoints + rewritten U, not one commit-tree per original commit
    assert len(commit_trees) == result.commit_tree_count == 3
    assert len(commit_trees) < 6
    # Reconnect check is O(1): first squashed add only, not every add.
    assert len(ancestor_calls) == 1
    assert ancestor_calls[0][0] == shas["a1"]


def test_newest_checkpoint_detects_mode(harness: GitHarness) -> None:
    """A Flatten-Checkpoint commit is detected for incremental mode."""
    shas = linear_history(harness)
    assert newest_checkpoint_sha(harness.path, shas["head"]) is None
    rewrite_history(
        harness.path,
        snapshot_sha=shas["head"],
        start_kept_tip=None,
        trail=SKIP,
    )
    preview = rev_parse(harness.path, REF_PREVIEW)
    assert newest_checkpoint_sha(harness.path, preview) == preview
    assert is_checkpoint_commit(harness.path, preview) is True


def test_newest_checkpoint_ignores_quoted_trailer(harness: GitHarness) -> None:
    """A docs commit that quotes Flatten-Checkpoint: true is not a checkpoint."""
    linear_history(harness)
    harness.update_file(
        "README.md",
        "see Flatten-Checkpoint: true\n",
        "1000000800",
        "docs: mention Flatten-Checkpoint: true",
        body="Do not treat Flatten-Checkpoint: true in this message as a checkpoint.",
    )
    quoted = harness.sha()
    assert newest_checkpoint_sha(harness.path, quoted) is None
    assert is_checkpoint_commit(harness.path, quoted) is False
    rewrite_history(
        harness.path,
        snapshot_sha=quoted,
        start_kept_tip=None,
        trail=SKIP,
    )
    preview = rev_parse(harness.path, REF_PREVIEW)
    checkpoint = newest_checkpoint_sha(harness.path, preview)
    assert checkpoint is not None
    assert is_checkpoint_commit(harness.path, checkpoint) is True
    harness.git("checkout", "-B", "main", preview)
    harness.update_file(
        "README.md",
        "quoted again\n",
        "1000000900",
        "docs: mention Flatten-Checkpoint: true again",
        body="Flatten-Checkpoint: true",
    )
    later = harness.sha()
    assert newest_checkpoint_sha(harness.path, later) == checkpoint


def _rewrite_commit() -> CommitInfo:
    """Return a non-add CommitInfo used as a rewrite op."""
    return CommitInfo(
        sha="aa" * 20,
        parents=("bb" * 20,),
        author_name="Bot",
        author_email="bot@example.com",
        author_date=1,
        tree="cc" * 20,
        subject="HUM-1",
        body="",
        name_status=(("M", "file.yaml"),),
    )


def test_lookup_iids_requires_token() -> None:
    """MR lookup without host/token/project_id is an error."""
    ops = [PlannedOp(kind="rewrite", commit=_rewrite_commit())]
    trail = PaperTrailConfig(skip_lookup=False)
    with pytest.raises(FlattenError, match="GITLAB_TOKEN"):
        _lookup_iids(ops, trail)


def test_apply_ops_skips_empty_checkpoint_and_requires_tip(
    harness: GitHarness,
) -> None:
    """An empty checkpoint is skipped; only an empty plan means no preview tip."""
    root = harness.initial_commit()
    with pytest.raises(FlattenError, match="no preview tip"):
        _apply_ops(
            harness.path,
            [PlannedOp(kind="checkpoint", adds=())],
            start_kept_tip=None,
            parent2_dates={},
            trail=SKIP,
            iids={},
            flattened_at="2026-01-01T00:00:00Z",
        )
    tree = harness.git("rev-parse", f"{root}^{{tree}}").stdout.strip()
    commit = CommitInfo(
        sha=root,
        parents=(),
        author_name="Test User",
        author_email="test@example.com",
        author_date=1000000000,
        tree=tree,
        subject="HUM-1",
        body="",
        name_status=(("M", "README.md"),),
    )
    preview_sha, checkpoint_count, _reused, rewritten_count, *_rest = _apply_ops(
        harness.path,
        [
            PlannedOp(kind="checkpoint", adds=()),
            PlannedOp(kind="rewrite", commit=commit),
        ],
        start_kept_tip=None,
        parent2_dates={},
        trail=SKIP,
        iids={},
        flattened_at="2026-01-01T00:00:00Z",
    )
    assert checkpoint_count == 0
    assert rewritten_count == 1
    assert run_git(harness.path, ["cat-file", "-t", preview_sha]).stdout.strip() == "commit"


def test_verify_rewrite_tree_mismatch(harness: GitHarness) -> None:
    """A non-empty snapshot vs preview diff aborts without moving flatten refs."""
    shas = linear_history(harness)
    with patch(
        "release_service_utils.scripts.flatten_advisory_history.rewrite.gitops.git_diff",
        return_value="tree mismatch\n",
    ):
        with pytest.raises(TreeMismatchError, match="git diff snapshot preview is not empty"):
            rewrite_history(
                harness.path,
                snapshot_sha=shas["head"],
                start_kept_tip=None,
                trail=SKIP,
            )
    for ref in (REF_PREVIEW, REF_FIRST_SQUASHED_ADD):
        missing = run_git(
            harness.path,
            ["show-ref", "--verify", "--quiet", ref],
            check=False,
        )
        assert missing.returncode != 0, ref


def test_verify_rewrite_reconnects_squashed_add(harness: GitHarness) -> None:
    """A squashed add still reachable from preview means old history reconnected."""
    with (
        patch(
            "release_service_utils.scripts.flatten_advisory_history.rewrite.gitops.git_diff",
            return_value="",
        ),
        patch(
            "release_service_utils.scripts.flatten_advisory_history.rewrite.gitops."
            "is_ancestor",
            return_value=True,
        ),
    ):
        with pytest.raises(FlattenError, match="still an ancestor"):
            _verify_rewrite(harness.path, "snap", "prev", "addsha")


def test_verify_rewrite_rejects_nonlinear_preview(harness: GitHarness) -> None:
    """rev-list vs first-parent count mismatch means a kept merge reconnected."""
    with (
        patch(
            "release_service_utils.scripts.flatten_advisory_history.rewrite.gitops.git_diff",
            return_value="",
        ),
        patch(
            "release_service_utils.scripts.flatten_advisory_history.rewrite.gitops."
            "rev_list_count",
            side_effect=[5, 3],
        ),
    ):
        with pytest.raises(FlattenError, match="not linear"):
            _verify_rewrite(harness.path, "snap", "prev", None)
