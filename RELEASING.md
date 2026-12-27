# Releasing Helix Data Services

Versions follow [Semantic Versioning](https://semver.org): `MAJOR.MINOR.PATCH`, with an optional pre-release
suffix (`1.2.0-rc.1`). Each release needs the owner's yes.

## What a release publishes

- **The tag `vX.Y.Z`** on the release commit.
- **GitHub Packages** (`https://maven.pkg.github.com/rmansoor/helix-data-services`): the parent pom and
  `com.crosswalkdata:helix-jdbc:X.Y.Z`, the shaded JDBC driver. The other modules aren't published.
- **The GitHub release `vX.Y.Z`:**
  - `helix-jdbc-X.Y.Z.jar`, the same bytes as the jar in GitHub Packages;
  - its `.sha256`;
  - notes that repeat the checksum.

## Where the version lives

`VERSION`, at the root, is the single source of truth. `main` always carries the next version as a snapshot
(`0.1.1-SNAPSHOT`). Only a release commit carries a plain version. `scripts/version.sh` copies the version into every
pom, and CI fails when they disagree.

## Cutting a release

1. Merge what goes in, and make sure `main` is green.
2. Go to **Actions › release › Run workflow** on `main`, and set:
   - **version**: leave it empty to release `VERSION` without `-SNAPSHOT`, or give one, such as `0.2.0` or
     `0.2.0-rc.1`.
   - **next**: where `main` goes afterwards: `patch` (default), `minor` or `major`.
3. The workflow:
   1. builds and tests that exact version through `build.yml`;
   2. pushes `Release X.Y.Z` (tagged `vX.Y.Z`) and `Next development version` to `main` in one atomic push;
   3. deploys from the tag and publishes the release.

   If `main` moved during the run, the push is refused and nothing is published: run it again.
4. Check the result:
   - the package version is listed under the repository's **Packages**;
   - the release has the jar and its `.sha256`;
   - `sha256sum helix-jdbc-X.Y.Z.jar` matches the notes.

A pre-release (`X.Y.Z-rc.N`) is published as a GitHub pre-release, and `main` stays on `X.Y.Z-SNAPSHOT`.
