# Releasing `github.com/useceleris/sdk-go-client`

A Go module has no registry upload. The version tag is the release. The **Release** workflow makes the tag and the GitHub release, after the checks pass and a reviewer approves. Do not push a version tag by hand.

## One-time setup

- A protected `release` branch. It holds the reviewed source of each release.
- A `release` environment with a required reviewer. The workflow selects this name, so do not change it.

## Prepare a release

1. Make sure that `main` has the changes and that its CI passes.
2. Make a `release-prep/x.y.z` branch from `main`.
3. Set `sdkVersion` in `constants.go` to the final `x.y.z`, three numbers without a suffix.
4. For a new major version 2 or higher, the module path in `go.mod` must end in `/vN`, and every import must use that path. The workflow stops if the path and the version do not agree.
5. Open a pull request from `release-prep/x.y.z` into `release`. Merge it after review.

## Release

1. In GitHub Actions, open **Release**. Click **Run workflow** and select the `release` branch. On any other branch, the workflow skips all jobs.
2. The workflow:
   - checks the version, the module path, and that the tag does not exist;
   - runs `make check` on Go 1.27, vet and the unit suites on Go 1.25 and 1.26, and the fuzz run.
3. The `publish` job waits at the `release` environment. Review the run, then select **Approve and deploy**.
4. The job makes the tag `vx.y.z` on the release commit and the GitHub release. Then it asks the Go module proxy for the version, so that `go get` and pkg.go.dev find it.

Release the client before the server. The server release builds against the client version that its `go.mod` requires, from the Go module proxy.

A tag that the proxy has served cannot change. To correct a bad release, release a new version.
