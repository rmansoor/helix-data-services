# Releasing Helix Data Services

Versions follow [Semantic Versioning](https://semver.org): `MAJOR.MINOR.PATCH`, with an optional pre-release
suffix (`1.2.0-rc.1`). Each release needs the owner's yes.

## What a release publishes

- **The tag `vX.Y.Z`** on the release commit.
- **GitHub Packages** (`https://maven.pkg.github.com/rmansoor/helix-data-services`): the parent pom and
  `com.crosswalkdata:helix-jdbc:X.Y.Z`, the shaded JDBC driver. The other modules aren't published.
- **The GitHub release `vX.Y.Z`:**
  - `helix-data-services-X.Y.Z.hpk`, the Helix plugin package, **signed** with the Helix plugin signing key
    (AWS KMS), so a server installs it without `allow-unsigned`;
  - its `.sha256`, and the SBOM `helix-data-services-X.Y.Z-sbom.json`;
  - `helix-jdbc-X.Y.Z.jar`, the same bytes as the jar in GitHub Packages, and its `.sha256`;
  - notes that repeat the checksums.

## Where the version lives

`VERSION`, at the root, is the single source of truth. `main` always carries the next version as a snapshot
(`0.1.1-SNAPSHOT`). Only a release commit carries a plain version. `scripts/version.sh` copies the version into every
pom, and CI fails when they disagree.

## Signing

The package is signed the same way as the helix-connectors packages. The release job signs in to AWS with GitHub's
OIDC token as the role `helix-plugin-signing-ci`, which may only sign with the KMS key `alias/helix-plugin-signing`,
and only for this repository's `main` branch and its `v*` tags. No AWS key is stored in GitHub. The repository
variables (not secrets) `AWS_SIGNING_ROLE_ARN`, `AWS_SIGNING_KEY` and `AWS_REGION` name the role, the key and the
region.

- The package is built and signed **before** anything is committed, tagged or deployed. The check that follows refuses
  an unsigned package (as a server with `allow-unsigned` off would), verifies the signature with the production public
  key in `.github/signing/helix-plugin-signing.pub` (the same key as `signing/` in helix-connectors) and checks every
  file against `SHA256SUMS`. If any of it fails, nothing is published.
- A release never goes out unsigned: without the three variables, or from a branch other than `main`, it stops.
- The package carries the jdbc jar built for the signing run; the release's `helix-jdbc-X.Y.Z.jar` is the one deployed
  from the tagged commit. Both come from the same sources, but their bytes can differ (timestamps inside the jar).

## Cutting a release

1. Merge what goes in, and make sure `main` is green.
2. Go to **Actions › release › Run workflow** on `main`, and set:
   - **version**: leave it empty to release `VERSION` without `-SNAPSHOT`, or give one, such as `0.2.0` or
     `0.2.0-rc.1`.
   - **next**: where `main` goes afterwards: `patch` (default), `minor` or `major`.
   - **dry-run**: see [Dry run](#dry-run).
3. The workflow:
   1. builds and tests that exact version through `build.yml`;
   2. builds the `.hpk`, signs it and checks the signature (see [Signing](#signing));
   3. pushes `Release X.Y.Z` (tagged `vX.Y.Z`) and `Next development version` to `main` in one atomic push;
   4. deploys from the tag and publishes the release.

   If `main` moved during the run, the push is refused and nothing is published: run it again.
4. Check the result:
   - the package version is listed under the repository's **Packages**;
   - the release has the `.hpk`, its `.sha256`, the SBOM, the jar and its `.sha256`;
   - `sha256sum` of the `.hpk` and of the jar match the notes;
   - `helix-plugins verify helix-data-services-X.Y.Z.hpk` (helix-plugin-core's command line) accepts the package
     with `allow-unsigned` off.

A pre-release (`X.Y.Z-rc.N`) is published as a GitHub pre-release, and `main` stays on `X.Y.Z-SNAPSHOT`.

## Dry run

Set **dry-run** to run everything except the publishing: the version check, `build.yml`, the package, the signature and
its check. No commit, tag, push, deploy or release is made; the package, its `.sha256` and the SBOM stay as the run's
artifact for 7 days. Use it after a change to the release workflow or to the signing setup. A dry run on `main` signs
(the role trusts `main`); from another branch it is checked unsigned, because the role would refuse.

## Version from the bump labels and approval (CWBA-1312)
Started without a version, the release workflow takes the last release tag and raises it by the highest `bump:*` label of the
pull requests merged since (`scripts/next-version.sh`; `bump:none` never produces a version; a merged PR without exactly one
bump label stops a real release). The dry run prints that version in its summary and then builds, signs and checks as before.
A real run checks first that the GitHub environment `release` exists and has a required reviewer (the owner creates it),
builds, and then waits at the `approve` job until the reviewer approves; signing, the push and the deploy come after.
The release commits are pushed over SSH with the release deploy key (`RELEASE_DEPLOY_KEY`), which the "required checks"
ruleset lets bypass. Pass `version` to release a specific version.
