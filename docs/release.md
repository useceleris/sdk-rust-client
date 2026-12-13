# Releasing `useceleris-client`

The **Release** workflow publishes the crate to crates.io with crates.io trusted publishing. The workflow gets a short-lived crates.io token only after a reviewer approves the `release` environment. No crates.io token is kept in the repository, in GitHub secrets, or on a developer machine. Do not run `cargo publish` by hand.

## One-time setup

The crate `useceleris-client` on crates.io has a GitHub trusted publisher with these values:

| Setting | Value |
| --- | --- |
| Owner | `useceleris` |
| Repository | `sdk-rust-client` |
| Workflow | `release.yml` |
| Environment | `release` |

The repository also has:

- a protected `release` branch, which holds the reviewed source of each release;
- a `release` environment with a required reviewer.

## Prepare a release

1. Make sure that `main` has the changes and that its CI passes.
2. Make a `release-prep/x.y.z` branch from `main`.
3. Set the final `x.y.z` version in `Cargo.toml`, three numbers without a suffix. Run `cargo check` so that `Cargo.lock` has the same version. The SDK version in message ids comes from `Cargo.toml`.
4. Open a pull request from `release-prep/x.y.z` into `release`. Merge it after review.

## Release

1. In GitHub Actions, open **Release**. Click **Run workflow** and select the `release` branch. On any other branch, the workflow skips all jobs.
2. The workflow:
   - checks that the version is final, and that it is not on crates.io and not tagged;
   - runs `make check` on Rust 1.88 and on stable, then `cargo publish --dry-run --locked`.
3. The `publish` job waits at the `release` environment. Review the run, then select **Approve and deploy**.
4. The job publishes the crate, then makes the tag `vx.y.z` on the release commit and the GitHub release.

Publish the client before the server. The server release builds against the client version on crates.io.

A crates.io version cannot be replaced. Do not run the workflow again after crates.io accepts a version. To correct a bad release, publish a new version, and yank the bad one if necessary.
