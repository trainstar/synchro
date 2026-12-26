# Release Synchro

`RELEASE.md` is the release runbook for Synchro. `VERSION` is the single version authority, and `CHANGELOG.md` is the source of GitHub release notes.

## Routine Release Flow

1. Merge the version preparation pull request into `master` and wait for Candidate CI to pass on that exact `master` commit.
2. Dispatch the `Release` workflow on `master`:
   ```sh
   gh workflow run Release --repo trainstar/synchro --ref master
   ```
3. Approve the protected `release` environment after the `build`, `sign-maven`, and `package-gate` jobs succeed.

The `publish` job creates the immutable `v<version>` and `api/go/v<version>` tags and publishes all public distributions in dependency order.

## One-Time Repository Setup

- Protect `master` (require pull requests and passing checks; block force pushes and deletion).
- Configure `release-signing` (no required reviewers; restricted to `master`) with `GPG_PRIVATE_KEY` and `GPG_PASSPHRASE` (plus optional `GPG_KEY_FINGERPRINT`). Only the isolated `sign-maven` job uses this environment.
- Configure `release` (one required reviewer; restricted to `master`) with `MAVEN_CENTRAL_USERNAME`, `MAVEN_CENTRAL_PASSWORD`, and `NPM_DIST_TAG_TOKEN` (used only for `npm dist-tag add latest`; package publication uses npm trusted OIDC).

## Preparing a Release (`X.Y.Z` or `X.Y.Z-rc.N`)

1. If the previous version was released, record it and its archive digest in `extensions/synchro-pg/update-origins.json`.
2. Add the reviewed extension upgrade script `extensions/synchro-pg/sql/synchro_pg--<current>--<next>.sql`. End the script with:
   ```sql
   UPDATE synchro.sync_extension_build
   SET installed_fingerprint = synchro.synchro_build_fingerprint(),
       installed_at = pg_catalog.now()
   WHERE singleton;
   ```
   Never edit a released update script (`make check-released-update-scripts` enforces immutability).
3. Update versions and release metadata:
   ```sh
   make set-version VERSION=X.Y.Z
   make update-conformance-catalog
   make release-npm-dry-run
   make rn-ios-pods
   make version-check
   ```
   Keep only the `Synchro` and `SynchroReactNative` entries updated in the example `Podfile.lock`.
4. Move `CHANGELOG.md` entries from `## [Unreleased]` into a dated `## [X.Y.Z] - YYYY-MM-DD` section (Keep a Changelog 1.1.0 format) and update the bottom comparison links.
5. Merge the preparation PR into `master`, confirm Candidate CI passed for the exact merged commit, and dispatch the `Release` workflow.

## Release Candidates (`X.Y.Z-rc.N`)

Release candidates go through the exact same gates as final releases with two differences:

- npm publishes under the `next` dist-tag (never `latest`).
- GitHub marks the release as a prerelease (never latest).

Never reuse a published candidate version. Fix defects in `X.Y.Z-rc.<N+1>`, then promote the accepted source to `X.Y.Z`.

## Automated Gates and Publication Order

| Gate | Purpose |
| --- | --- |
| Candidate | Source quality, security scans, and full server/client CI on the exact `master` commit. |
| Package | Sealed distributions pass clean-install lifecycle and upgrade verification on all supported cells (Ubuntu 24.04 PG18, Swift/iOS, Kotlin/Android, React Native iOS/Android). |
| Sign | Isolated `sign-maven` job creates and verifies detached GPG signatures for Maven payloads. |
| Publish | After manual approval, attests sealed artifacts, creates `v<version>` and `api/go/v<version>`, publishes GitHub Release, Maven Central, and npm (`candidate` or `next`). |
| Public | Verifies public bytes, digests, provenance, and clean external consumer builds before promoting npm `latest` and GitHub latest. |

## Failure Recovery and Rollback

Never move tags, replace published bytes, or rebuild an existing published version. Fix any published defect in a new patch version (`X.Y.Z+1`).

To resume a failed or cancelled Release run that already sealed its candidate artifacts (retained 90 days):

```sh
gh workflow run Release --repo trainstar/synchro --ref master -f resume_run_id="<ORIGINAL_RUN_ID>"
```

| Observed state | Action |
| --- | --- |
| Failure before tags with retained sealed receipt | Fix the failing credential or external dependency and resume using `resume_run_id`. |
| GitHub draft or partial registry publish | Resume with `resume_run_id`; the workflow verifies existing published bytes and completes remaining steps without re-uploading matching payloads. |
| Published bytes, tag, or source SHA mismatch | Stop immediately and investigate; never overwrite or reuse the version. |
| Product or dependency defect found before publish | Merge the fix to `master` and start a new candidate run (do not resume). |

## References

- [Support policy](docs/src/content/docs/reference/support-policy.mdx)
- [Testing evidence](docs/src/content/docs/spec/07-release-verification.mdx)
- [Deployment guide](docs/src/content/docs/operations/deployment.mdx)
