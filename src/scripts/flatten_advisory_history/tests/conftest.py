"""Git fixtures for flatten_advisory_history tests."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from release_service_utils.scripts.flatten_advisory_history.flatten_advisory_history import (
    main,
)
from release_service_utils.scripts.flatten_advisory_history.gitops import (
    REF_CUTOVER_MAIN,
    REF_EXPECTED_MAIN,
    REF_FIRST_SQUASHED_ADD,
    REF_PREVIEW,
    REF_SNAPSHOT,
)

ADD_PREFIX = "[Konflux Release] new advisory for"


class GitHarness:
    """A real git repo under tmp_path with dated commits."""

    def __init__(self, path: Path) -> None:
        """Initialize a git repo at *path*."""
        self.path = path
        self.path.mkdir(parents=True, exist_ok=True)
        self.git("init", "-b", "main")
        self.git("config", "user.name", "Test User")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "commit.gpgsign", "false")
        self.git("config", "core.hooksPath", "/dev/null")

    def git(
        self,
        *args: str,
        check: bool = True,
        env: dict[str, str] | None = None,
        input_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Run a git command in this repo."""
        full_env = os.environ.copy()
        full_env["GIT_AUTHOR_NAME"] = full_env.get("GIT_AUTHOR_NAME", "Test User")
        full_env["GIT_AUTHOR_EMAIL"] = full_env.get("GIT_AUTHOR_EMAIL", "test@example.com")
        full_env["GIT_COMMITTER_NAME"] = full_env.get("GIT_COMMITTER_NAME", "Test User")
        full_env["GIT_COMMITTER_EMAIL"] = full_env.get(
            "GIT_COMMITTER_EMAIL", "test@example.com"
        )
        if env:
            full_env.update(env)
        return subprocess.run(
            ["git", *args],
            cwd=self.path,
            env=full_env,
            input=input_text,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=check,
        )

    def sha(self, ref: str = "HEAD") -> str:
        """Return the SHA for *ref*."""
        return self.git("rev-parse", ref).stdout.strip()

    def commit_files(
        self,
        message: str,
        files: dict[str, str],
        date: str,
        *,
        author_name: str = "Test User",
        author_email: str = "test@example.com",
    ) -> str:
        """Write *files*, commit with *message* and pinned *date*, return SHA."""
        for rel, content in files.items():
            path = self.path / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
            self.git("add", rel)
        env = {
            "GIT_AUTHOR_NAME": author_name,
            "GIT_AUTHOR_EMAIL": author_email,
            "GIT_AUTHOR_DATE": date,
            "GIT_COMMITTER_NAME": author_name,
            "GIT_COMMITTER_EMAIL": author_email,
            "GIT_COMMITTER_DATE": date,
        }
        self.git("commit", "-m", message, env=env)
        return self.sha()

    def initial_commit(self, date: str = "1000000000") -> str:
        """Create the non-add root commit."""
        return self.commit_files("Initial commit", {"README.md": "root\n"}, date)

    def add_advisory(self, name: str, date: str, content: str | None = None) -> str:
        """Create a FF add commit for *name*."""
        body = content if content is not None else f"advisory: {name}\n"
        return self.commit_files(
            f"{ADD_PREFIX} {name}",
            {f"data/advisories/{name}.yaml": body},
            date,
        )

    def update_file(
        self,
        rel: str,
        content: str,
        date: str,
        subject: str,
        body: str = "",
    ) -> str:
        """Modify an existing file (HUM/docs-style non-add)."""
        message = subject if not body else f"{subject}\n\n{body}"
        return self.commit_files(message, {rel: content}, date)

    def merge_add(
        self,
        name: str,
        *,
        inner_date: str,
        merge_date: str,
        digest: str,
        content: str | None = None,
    ) -> tuple[str, str]:
        """Create a stage-shaped konflux-advisory merge add.

        Returns ``(inner_sha, merge_sha)``.
        """
        main_sha = self.sha()
        branch = f"konflux-advisory-tenant-{digest}"
        self.git("checkout", "-b", branch)
        inner = self.add_advisory(name, inner_date, content)
        self.git("checkout", "main")
        env = {
            "GIT_AUTHOR_DATE": merge_date,
            "GIT_COMMITTER_DATE": merge_date,
        }
        subject = f"Merge branch '{branch}' into 'main'"
        self.git("merge", "--no-ff", "-m", subject, branch, env=env)
        self.git("branch", "-D", branch)
        assert self.sha("HEAD^") == main_sha
        return inner, self.sha()

    def docs_merge(self, date: str, *, from_ref: str | None = None) -> str:
        """Create an unrelated two-parent docs merge and return its SHA."""
        start = from_ref or self.sha()
        self.git("checkout", "-b", "docs", start)
        self.commit_files("docs: note", {"docs/note.md": f"note {date}\n"}, date)
        self.git("checkout", "main")
        env = {"GIT_AUTHOR_DATE": date, "GIT_COMMITTER_DATE": date}
        self.git(
            "merge",
            "--no-ff",
            "-m",
            "Merge branch 'docs' into 'main'\n\nSee merge request group/project!9",
            "docs",
            env=env,
        )
        self.git("branch", "-D", "docs")
        return self.sha()

    def add_origin(self, bare: Path) -> None:
        """Create a bare origin and push main."""
        subprocess.run(
            ["git", "init", "--bare", "-b", "main", str(bare)],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        subprocess.run(
            ["git", "config", "receive.advertisePushOptions", "true"],
            cwd=bare,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.git("remote", "add", "origin", str(bare))
        self.git("push", "-u", "origin", "main")


@pytest.fixture
def harness(tmp_path: Path) -> GitHarness:
    """Return an initialized git repo."""
    return GitHarness(tmp_path / "advisories")


def linear_history(harness: GitHarness) -> dict[str, str]:
    """Build Root, A, A, U, A, A and return named SHAs."""
    shas = {
        "root": harness.initial_commit("1000000000"),
        "a1": harness.add_advisory("pkg-a", "1000000100"),
        "a2": harness.add_advisory("pkg-b", "1000000200"),
    }
    shas["u"] = harness.update_file(
        "data/advisories/pkg-a.yaml",
        "advisory: pkg-a updated\n",
        "1000000300",
        "HUM-1 update pkg-a",
    )
    shas["a3"] = harness.add_advisory("pkg-c", "1000000400")
    shas["a4"] = harness.add_advisory("pkg-d", "1000000500")
    shas["head"] = harness.sha()
    return shas


def rewrite_cli(repo: Path, *flags: str) -> int:
    """Run rewrite with --skip-mr-lookup against HEAD (no origin required)."""
    return main(
        [
            "--repo",
            str(repo),
            "--source-ref",
            "HEAD",
            "rewrite",
            "--skip-mr-lookup",
            *flags,
        ]
    )


def reset_as_flattened_clone(harness: GitHarness) -> None:
    """Make main the flattened tip and drop flatten refs (fresh clone)."""
    preview = harness.sha(REF_PREVIEW)
    harness.git("checkout", "-B", "main", preview)
    for ref in (
        REF_SNAPSHOT,
        REF_PREVIEW,
        REF_EXPECTED_MAIN,
        REF_CUTOVER_MAIN,
        REF_FIRST_SQUASHED_ADD,
    ):
        harness.git("update-ref", "-d", ref, check=False)
