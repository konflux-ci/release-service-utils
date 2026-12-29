# push-artifacts-to-storage (release-service-utils)

Python module: `push_artifacts_to_storage` / `release_service_utils.tasks.managed.push_artifacts_to_storage`.

## Catalog wiring (release-service-catalog follow-up)

Companion catalog plan: wire Tekton task + `push-artifacts-to-storage` pipeline.

### Task step env (Python)

| Variable | Purpose |
|----------|---------|
| `PARAM_DATA_DIR` | Workspace root (existing) |
| `PARAM_SNAPSHOT_PATH` | Relative snapshot JSON path (existing) |
| `PARAM_DATA_PATH` | Relative data JSON path (existing) |
| `PARAM_SNAPSHOT_BUILD_ID` | Build id (existing) |
| `PARAM_SNAPSHOT_NAMESPACE` | Namespace (existing) |
| `PARAM_ORAS_CP_TARGET` | `pulp-tool transfer --oras-cp-target` (Konflux TA / ociStorage) |
| `PARAM_USE_PULP_ORAS_CP_TARGET` | `true` → boolean `transfer --pulp-oras-cp-target` (build-id mode only) |
| `PARAM_PULP_ORAS_CP_TARGET` | Legacy alias: registry URL → `--oras-cp-target`, or `true` → pulp flag |
| `PARAM_OCI_STORAGE` | Konflux trusted-artifacts / ORAS registry (`side-tag`, `update-build`) |
| `PARAM_SIDE_TAG` | Optional testing promotion `--side-tag` |
| `PARAM_SOURCE_PULP_CONFIG` | Optional `--source-config` path |
| `PARAM_FILES_BASE_PATH` | `update-build --files-base-path` (default `/var/workdir/results`) |
| `PARAM_PULP_RESULTS_JSON` | Optional override for `update-build --results-json` |
| `PARAM_RELEASE_ARTIFACT_HOSTS` | Comma-separated hosts → `update-build` (default `packages.redhat.com`) |
| `PARAM_BUILD_ARTIFACT_HOSTS` | Comma-separated build-registry hosts → `transfer` (default `quay.io`) |
| `RESULT_PULP_MANIFEST_URL` | Tekton result file for unpinned OCI URL |
| `RESULT_PULP_MANIFEST_DIGEST` | Tekton result file for `sha256:…` digest |

Aliases: `PARAM_ARTIFACT_RESULTS_URL` / `PARAM_ARTIFACT_RESULTS_DIGEST` if result env names differ.

### Pipeline

- Pass `pulpOrasCpTarget` (often same as `ociStorage` until E1-T3).
- Chain `promote-koji-draft-build` `sourceDataArtifact` from **`push-artifacts-to-storage.results.sourceDataArtifact`**, not `reduce-snapshot`.
- Keep `use-trusted-artifact` → Python → `create-trusted-artifact` (task already structured).

### Snapshot vs OCI updates

| Command | Snapshot file | OCI / Tekton |
|---------|---------------|--------------|
| `transfer` | `--snapshot-path` + `--oras-cp-target` (per-component OCI ref) or `--pulp-oras-cp-target` (no `--artifact-location`) updates `containerImage`; side-tag sets root `pulpResultsOciManifest` | Optional `--artifact-results` |
| `update-build` | **Unchanged** — existing component `pulpResultsOciManifest` is only the `--results-json` input ref | Required `--artifact-results` for new digest |

### transfer vs update-build

Per component, inspect `pulpResultsOciManifest` (or `PARAM_COMPONENT_PULP_REF_FIELD`):

| Host | Command | Rationale |
|------|---------|-----------|
| `packages.redhat.com` (or `PARAM_RELEASE_ARTIFACT_HOSTS`) | `update-build` | Artifacts already on release artifact storage |
| `quay.io` (or `PARAM_BUILD_ARTIFACT_HOSTS`) | `transfer` | Draft / build-namespace promotion; full promote + snapshot rewrite |

If there is no OCI ref but `PARAM_PROMOTED_FIELD` is set (e.g. legacy
`source_pulp_href`), `update-build` is still used.

`update-build` does not rewrite snapshot JSON in the workspace.

Override host lists and field names until E1-T3.