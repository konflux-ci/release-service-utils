# update_infra_deployments.py

Clones a GitHub repository, runs an optional sandboxed Python script from the
ReleasePlanAdmission data, and opens or refreshes a pull request with the
changed files.

Source: [`update_infra_deployments.py`](https://github.com/konflux-ci/release-service-utils/blob/main/src/tasks/managed/update_infra_deployments/update_infra_deployments.py)

The catalog task [`update-infra-deployments`](https://github.com/konflux-ci/release-service-catalog/blob/development/tasks/managed/update-infra-deployments/update-infra-deployments.yaml)
runs this script as a step in managed release pipelines such as `rhtap-service-push`.

## Flow

1. Read `targetGHRepo` from the data, defaulting to the task parameter
   `defaultTargetGHRepo` (`redhat-appstudio/infra-deployments`).
2. Clone that repository and run the `infraDeploymentUpdates` script in
   [RestrictedPython](https://restrictedpython.readthedocs.io/): no imports,
   no `open()`, no attribute traversal. File access is limited to the clone.
3. Commit the changed paths, force-push them to the PR branch, and open the PR
   or update the body of the existing one.

## Data keys

| Key | Type | Meaning |
|-----|------|---------|
| `targetGHRepo` | string | GitHub repository to clone and open the PR against |
| `githubAppID` | string | GitHub App ID, overrides the task default |
| `githubAppInstallationID` | string | App installation ID, overrides the task default |
| `infraDeploymentUpdates` | string | Sandboxed Python script that edits files before the PR |
| `perComponentPRBranches` | bool | Use one PR branch per component instead of one per source repository |

### Script functions

The sandbox exposes four functions:

- `read(path)` — file contents from the clone
- `write(path, content)` — replace a file
- `replace(path, regex, replacement)` — `re.subn` on a file; replacement may
  use `{{ revision }}`, which expands to the snapshot revision
- `tag(component, regex)` — tag lookup for a snapshot component. It raises when
  the component is absent from the snapshot, when the component's image
  reference has only a digest and therefore no tag (pre-publish images), and
  when the tag does not match `regex`.

Reading the component name is not possible from the script.

## PR branch naming

The branch is the last path segment of the snapshot component's source git URL,
e.g. `https://gitlab.example.com/org/images` → `images`. All components built
from the same repository therefore share one branch, and a later release of a
different component force-pushes the branch from the base commit, dropping the
earlier release's changes.

Set `perComponentPRBranches: true` in the RPA data to get a branch under
`release-components/<repo>/<component>`: branch `images`, component
`images-kaexporter` → `release-components/images/images-kaexporter`. Releases
of different components then update separate PRs. The full component name is
used because components `exporter` and `images-exporter` would otherwise both
map to `images-exporter`. The `release-components/` prefix keeps component
branches clear of the repository-derived branch: Git cannot hold both `images`
and `images/<component>` because one ref is a prefix of the other, and a repo
named `images-exporter` would collide with `images-exporter` itself. A source
repository literally named `release-components` would create the conflicting
default branch `release-components`, so that name is reserved while the flag is
in use. When the snapshot has no component name, the flag is ignored and the
repository-derived branch is used.

The flag requires a single-component snapshot, because with several components
in the snapshot there is no reliable way to tell which one the release was
built for. Enable `singleComponentMode` in the RPA data so `reduce-snapshot`
keeps only the built component; otherwise the task fails with an error.

The PR title is always `<branch> update`; the branch is created or recreated
from the base commit on every run, so each PR carries one release commit.
