"""Git CLI wrappers used only by flatten_advisory_history.

Stay on the git CLI (not git-filter-repo). Do not add these helpers to
``vcs.git`` — they are flatten-specific (commit-tree, create-only refspec
push, first-parent log parse).
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from release_service_utils.helpers.vcs import git as vcs_git

REF_SNAPSHOT = "refs/flatten/snapshot"
REF_PREVIEW = "refs/flatten/preview"
REF_EXPECTED_MAIN = "refs/flatten/expected-main"
REF_CUTOVER_MAIN = "refs/flatten/cutover-main"
REF_FIRST_SQUASHED_ADD = "refs/flatten/first-squashed-add"

LOG_FORMAT = "%x1e%H%x1f%P%x1f%an%x1f%ae%x1f%at%x1f%T%x1f%s%x00%b%x00"
COMMITTER_DATE_IS_AUTHOR_DATE = "--committer-date-is-author-date"


class FlattenError(Exception):
    """Flatten CLI failure."""


class UnexpectedAddError(FlattenError):
    """Commit looks like an advisory add but the first-parent diff is not add-only."""


class OctopusMergeError(FlattenError):
    """History contains a merge with more than two parents."""


class DirtyWorktreeError(FlattenError):
    """Rewrite refused because the worktree is dirty."""


class ModeError(FlattenError):
    """Requested flatten mode does not match detected history."""


class MissingRefError(FlattenError):
    """A required flatten ref is missing."""


class TreeMismatchError(FlattenError):
    """Flattened tip tree does not match the snapshot or origin/main."""


class LeaseFailureError(FlattenError):
    """Force-with-lease rejected because origin/main moved."""


class ProtectionError(FlattenError):
    """GitLab rejected a force-push to protected main."""


class CherryPickError(FlattenError):
    """Cherry-pick conflicted, was empty, or left a tree mismatch."""


@dataclass(frozen=True)
class CommitInfo:
    """One first-parent commit from the flatten walk."""

    sha: str
    parents: tuple[str, ...]
    author_name: str
    author_email: str
    author_date: int
    tree: str
    subject: str
    body: str
    name_status: tuple[tuple[str, str], ...] = field(default_factory=tuple)

    @property
    def first_parent(self) -> str | None:
        """Return the first parent SHA, or None for a root commit."""
        return self.parents[0] if self.parents else None

    @property
    def parent_count(self) -> int:
        """Return the number of parents."""
        return len(self.parents)

    @property
    def message(self) -> str:
        """Return subject plus body as a commit message."""
        if self.body:
            return f"{self.subject}\n\n{self.body}".rstrip() + "\n"
        return f"{self.subject}\n"


def run_git(
    repo: Path,
    args: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    check: bool = True,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run ``git *args`` in *repo* and return the completed process."""
    argv = ["git", *[str(a) for a in args]]
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    result = subprocess.run(
        argv,
        cwd=repo,
        env=full_env,
        input=input_text,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if check and result.returncode != 0:
        raise subprocess.CalledProcessError(
            result.returncode,
            argv,
            output=result.stdout,
            stderr=result.stderr,
        )
    return result


def remote_url(repo: Path, name: str = "origin") -> str:
    """Return the configured URL for remote *name*."""
    return run_git(repo, ["remote", "get-url", name]).stdout.strip()


def rev_parse(repo: Path, ref: str) -> str:
    """Return the object name for *ref*."""
    return vcs_git.rev_parse(repo, ref)


def ref_exists(repo: Path, ref: str) -> bool:
    """Return True when *ref* exists in *repo*."""
    result = run_git(
        repo,
        ["show-ref", "--verify", "--quiet", ref],
        check=False,
    )
    if result.returncode == 0:
        return True
    # Allow raw SHAs / tags / HEAD via rev-parse.
    result = run_git(repo, ["rev-parse", "--verify", "--quiet", ref], check=False)
    return result.returncode == 0 and bool((result.stdout or "").strip())


def update_ref(repo: Path, ref: str, sha: str) -> None:
    """Point *ref* at *sha*."""
    run_git(repo, ["update-ref", ref, sha])


def delete_ref(repo: Path, ref: str) -> None:
    """Delete *ref* when it exists."""
    run_git(repo, ["update-ref", "-d", ref], check=False)


def is_dirty(repo: Path) -> bool:
    """Return True when the worktree or index has local changes."""
    result = run_git(repo, ["status", "--porcelain"])
    return bool((result.stdout or "").strip())


def git_diff(repo: Path, left: str, right: str) -> str:
    """Return ``git diff left right`` text."""
    return run_git(repo, ["diff", left, right]).stdout or ""


def rev_list_count(repo: Path, ref: str, *, first_parent: bool = False) -> int:
    """Return ``git rev-list --count`` for *ref*."""
    args = ["rev-list", "--count"]
    if first_parent:
        args.append("--first-parent")
    args.append(ref)
    return int(run_git(repo, args).stdout.strip() or "0")


def sha_exists(repo: Path, sha: str) -> bool:
    """Return True when *sha* is present in the object database."""
    result = run_git(repo, ["cat-file", "-e", f"{sha}^{{commit}}"], check=False)
    return result.returncode == 0


def is_ancestor(repo: Path, maybe_ancestor: str, ref: str) -> bool:
    """Return True when *maybe_ancestor* is an ancestor of *ref* (inclusive)."""
    return vcs_git.is_ancestor(repo, maybe_ancestor, ref)


def is_first_parent_ancestor(repo: Path, maybe_ancestor: str, tip: str) -> bool:
    """Return True when *maybe_ancestor* is on *tip*'s first-parent chain.

    ``A..T`` excludes every ancestor of A, so a ``rev-list --count --first-parent``
    comparison can accept a boundary that is only a second parent of T.
    """
    ancestor = rev_parse(repo, maybe_ancestor)
    tip_sha = rev_parse(repo, tip)
    if ancestor == tip_sha:
        return True
    if not is_ancestor(repo, ancestor, tip_sha):
        return False
    result = run_git(repo, ["rev-list", "--first-parent", tip_sha])
    for line in (result.stdout or "").splitlines():
        if line.strip() == ancestor:
            return True
    return False


def parse_first_parent_log(text: str) -> list[CommitInfo]:
    """Parse the flatten ``git log --first-parent --name-status`` stream."""
    commits: list[CommitInfo] = []
    if not text:
        return commits
    for part in text.split("\x1e"):
        if "\x00" not in part:
            continue
        header, rest = part.split("\x00", 1)
        if "\x00" not in rest:
            body, files = rest, ""
        else:
            body, files = rest.split("\x00", 1)
        fields = header.split("\x1f")
        if len(fields) < 7:
            continue
        sha, parents_s, author_name, author_email, author_date_s, tree, subject = fields[:7]
        if not sha:
            continue
        parents = tuple(p for p in parents_s.split() if p)
        name_status: list[tuple[str, str]] = []
        for line in files.splitlines():
            stripped = line.strip("\n")
            if not stripped:
                continue
            status, sep, path = stripped.partition("\t")
            if not sep:
                continue
            name_status.append((status, path))
        commits.append(
            CommitInfo(
                sha=sha,
                parents=parents,
                author_name=author_name,
                author_email=author_email,
                author_date=int(author_date_s),
                tree=tree,
                subject=subject,
                body=body.strip("\n"),
                name_status=tuple(name_status),
            )
        )
    return commits


def load_first_parent_history(repo: Path, revision_range: str) -> list[CommitInfo]:
    """Load first-parent commits for *revision_range* in oldest-first order.

    Uses one ``git log --first-parent --reverse --name-status`` process.
    """
    result = run_git(
        repo,
        [
            "log",
            "--first-parent",
            "--reverse",
            "--name-status",
            f"--format={LOG_FORMAT}",
            revision_range,
        ],
    )
    return parse_first_parent_log(result.stdout or "")


def author_dates_batch(repo: Path, shas: Sequence[str]) -> dict[str, int]:
    """Return author unix timestamps for *shas* via one ``git log --no-walk``."""
    unique = [sha for sha in dict.fromkeys(shas) if sha]
    if not unique:
        return {}
    result = run_git(repo, ["log", "--no-walk=sorted", "--format=%H %at", *unique])
    dates: dict[str, int] = {}
    for line in (result.stdout or "").splitlines():
        sha, _, timestamp = line.partition(" ")
        if sha and timestamp.isdigit():
            dates[sha] = int(timestamp)
    return dates


def commit_tree(
    repo: Path,
    tree: str,
    *,
    parents: Sequence[str],
    author_name: str,
    author_email: str,
    author_date: int,
    message: str,
) -> str:
    """Create a commit object with *tree* and return its SHA.

    Committer identity and date match the author (invariant 5 / 6).
    """
    date = str(author_date)
    env = {
        "GIT_AUTHOR_NAME": author_name,
        "GIT_AUTHOR_EMAIL": author_email,
        "GIT_AUTHOR_DATE": date,
        "GIT_COMMITTER_NAME": author_name,
        "GIT_COMMITTER_EMAIL": author_email,
        "GIT_COMMITTER_DATE": date,
    }
    args: list[str] = ["commit-tree", tree]
    for parent in parents:
        args.extend(["-p", parent])
    if not message.endswith("\n"):
        message = f"{message}\n"
    result = run_git(repo, args, env=env, input_text=message)
    return result.stdout.strip()


def create_only_push(
    repo: Path,
    *,
    source: str,
    branch: str,
    remote: str = "origin",
    ci_skip: bool = False,
) -> None:
    """Create *branch* on *remote* from *source* with an empty dest lease.

    Fails if ``refs/heads/<branch>`` already exists. *source* must be an
    explicit ref or SHA — never ``HEAD``. Pass *ci_skip* so GitLab does not
    create a pipeline on the new branch.
    """
    dest = f"refs/heads/{branch}"
    if vcs_git.remote_branch_exists(repo, branch, remote=remote):
        raise FlattenError(
            f"{dest} already exists on {remote}; pass a new name for a same-day retry"
        )
    argv: list[str] = ["push"]
    if ci_skip:
        argv.extend(["--progress", "-o", "ci.skip"])
    argv.extend(
        [
            f"--force-with-lease={dest}:",
            remote,
            f"{source}:{dest}",
        ]
    )
    try:
        run_git(repo, argv)
    except subprocess.CalledProcessError as exc:
        stderr = (exc.stderr or "").strip()
        raise FlattenError(
            f"create-only push of {dest} failed (does the ref already exist?): {stderr}"
        ) from exc


def force_lease_push_ci_skip(
    repo: Path,
    *,
    source: str,
    dest_branch: str,
    expected: str,
    remote: str = "origin",
) -> None:
    """Force-push *source* to *dest_branch* with lease *expected* and ``ci.skip``."""
    dest = f"refs/heads/{dest_branch}"
    try:
        run_git(
            repo,
            [
                "push",
                "--progress",
                "-o",
                "ci.skip",
                f"--force-with-lease={dest}:{expected}",
                remote,
                f"{source}:{dest}",
            ],
        )
    except subprocess.CalledProcessError as exc:
        stderr = exc.stderr or ""
        combined = f"{stderr}\n{exc.output or ''}".lower()
        if "protected" in combined or "pre-receive hook declined" in combined:
            raise ProtectionError(
                "GitLab rejected the force-push to protected main. Tick Allowed "
                "to force push on protected main (do not unprotect), then retry "
                "apply-main."
            ) from exc
        # "failed to push some refs" is generic (auth, network, protection).
        # Only stale-info means the lease SHA no longer matches origin/main.
        if "stale info" in combined:
            raise LeaseFailureError(
                "force-with-lease failed because origin/main moved. Re-run " "apply-main."
            ) from exc
        raise FlattenError(f"git push failed: {stderr.strip()}") from exc


def fetch_remote_ref(repo: Path, remote: str, ref: str) -> None:
    """Fetch *ref* from *remote*."""
    run_git(repo, ["fetch", remote, ref])


def try_fetch_ref(repo: Path, remote: str, ref: str) -> bool:
    """Fetch *ref* from *remote*. Return True when git succeeds."""
    result = run_git(repo, ["fetch", "--no-tags", remote, ref], check=False)
    return result.returncode == 0


def fetch_prune(repo: Path, remote: str = "origin") -> None:
    """Fetch *remote* and delete stale remote-tracking refs."""
    run_git(repo, ["fetch", "--prune", remote])


def checkout_detached(repo: Path, ref: str) -> None:
    """Check out *ref* as a detached HEAD (does not create ``refs/heads/preview``)."""
    run_git(repo, ["checkout", "--detach", ref])


def cherry_pick_commit(
    repo: Path,
    sha: str,
    *,
    mainline: int | None = None,
) -> None:
    """Cherry-pick *sha* with committer date pinned to the author date.

    Pass ``--committer-date-is-author-date`` when git supports it on
    cherry-pick; always set ``GIT_COMMITTER_DATE`` from ``%at`` as well
    because some git builds only expose that flag on rebase. ``--allow-empty``
    keeps commits that were already empty in the original history.
    """
    author_date = run_git(repo, ["log", "-1", "--format=%at", sha]).stdout.strip()
    env = {"GIT_COMMITTER_DATE": author_date}
    args = ["cherry-pick", "--allow-empty", COMMITTER_DATE_IS_AUTHOR_DATE]
    if mainline is not None:
        args.extend(["-m", str(mainline)])
    args.append(sha)
    result = run_git(repo, args, env=env, check=False)
    if result.returncode == 129:
        args = [part for part in args if part != COMMITTER_DATE_IS_AUTHOR_DATE]
        result = run_git(repo, args, env=env, check=False)
    if result.returncode != 0:
        stderr = (result.stderr or "") + (result.stdout or "")
        raise CherryPickError(
            f"cherry-pick of {sha} failed. Inspect the worktree; do not skip or "
            f"squash commits to empty the diff.\n{stderr.strip()}"
        )


def amend_commit_message(
    repo: Path,
    message: str,
    *,
    author_name: str,
    author_email: str,
    author_date: int,
) -> None:
    """Replace HEAD's message while keeping author/committer dates pinned."""
    date = str(author_date)
    env = {
        "GIT_AUTHOR_NAME": author_name,
        "GIT_AUTHOR_EMAIL": author_email,
        "GIT_AUTHOR_DATE": date,
        "GIT_COMMITTER_NAME": author_name,
        "GIT_COMMITTER_EMAIL": author_email,
        "GIT_COMMITTER_DATE": date,
    }
    if not message.endswith("\n"):
        message = f"{message}\n"
    run_git(repo, ["commit", "--amend", "--allow-empty", "-m", message], env=env)


def remote_branches_containing(repo: Path, sha: str) -> list[str]:
    """Return remote-tracking branch names that contain *sha*."""
    result = run_git(repo, ["branch", "-r", "--contains", sha], check=False)
    if result.returncode != 0:
        return []
    names: list[str] = []
    for line in (result.stdout or "").splitlines():
        name = line.strip()
        if not name or " -> " in name:
            continue
        names.append(name)
    return names


def ls_remote_heads(repo: Path, pattern: str = "", remote: str = "origin") -> list[str]:
    """Return remote branch names matching *pattern* (no ``refs/heads/`` prefix)."""
    args = ["ls-remote", "--heads", remote]
    if pattern:
        args.append(pattern)
    result = run_git(repo, args, check=False)
    names: list[str] = []
    for line in (result.stdout or "").splitlines():
        if not line.strip():
            continue
        _sha, _, ref = line.partition("\t")
        if not ref:
            _sha, _, ref = line.partition(" ")
        name = ref.strip().removeprefix("refs/heads/")
        if name:
            names.append(name)
    return names


def ls_remote_tags(repo: Path, remote: str = "origin") -> list[tuple[str, str]]:
    """Return ``(sha, tag_ref)`` pairs from ``git ls-remote --tags``."""
    result = run_git(repo, ["ls-remote", "--tags", remote])
    tags: list[tuple[str, str]] = []
    for line in (result.stdout or "").splitlines():
        if not line.strip():
            continue
        sha, _, ref = line.partition("\t")
        if not ref:
            sha, _, ref = line.partition(" ")
        tags.append((sha.strip(), ref.strip()))
    return tags
