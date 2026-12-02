# Contributing to HDFS for Go

Thanks for helping improve HDFS for Go! Bug reports, feature requests,
documentation fixes and pull requests are all welcome.

## Reporting issues

When filing a bug, please include:

- the HDFS for Go version (`hdfs --version` or the module version),
- the Hadoop distribution and version (2.2.x through 3.x are supported),
- how the client is authenticated (simple auth, Kerberos, or delegation
  token), including whether RPC/data-transfer protection is enabled,
- the command or code that failed, and the full error message.

Please do not run the end-to-end tests against a production cluster; they
create, modify and delete files under `/_test`.

## Development setup

Go 1.25 or newer is required. The library and CLI are pure Go and build
without cgo.

```bash
git clone https://github.com/wgzhao/hdfs.git
cd hdfs
make          # build ./hdfs
make test     # build, run Go tests, then the bats CLI tests
```

The `Makefile` and shell scripts are Unix-oriented. On Windows, use
`go build ./cmd/hdfs` and `go test ./...` directly.

## Tests

The root package tests are end-to-end tests against a live HDFS cluster. They
read configuration through `HADOOP_CONF_DIR` / `HADOOP_HOME` and expect the
fixtures created by `.github/scripts/fixtures.sh` under `/_test`, along with
the users `gohdfs1` and `gohdfs2`. CI provisions a local Hadoop cluster with
`.github/scripts/install-hdfs.sh` before running them.

Cluster-independent tests live in `hadoopconf/` and
`internal/{rpc,sasl,transfer}`:

```bash
go test ./hadoopconf ./internal/...
```

CLI behavior is covered by bats scripts in `cmd/hdfs/test/`; `helper.bash`
defines the assertion helpers and points at the locally built `./hdfs`:

```bash
make hdfs
bats ./cmd/hdfs/test/ls.bats
```

When adding filesystem behavior, extend the end-to-end tests in the root
package rather than introducing mocks. Follow the existing `getClient`,
`getClientForUser` and `getClientForSuperUser` helpers in `client_test.go`.

## Protobuf changes

Generated `.pb.go` files under `internal/protocol/` must not be edited by
hand. If a vendored `.proto` file changes:

```bash
make clean-protos
make
```

This requires `protoc` and `protoc-gen-go`.

## Pull requests

- Keep changes focused; separate refactors from behavior changes.
- Build and test before opening a PR (`make test`, or the relevant subset).
- CI runs the full Go and bats suite against a live cluster on pull requests
  targeting `master`.
- Describe the motivation and any user-visible behavior changes in the PR
  description.

## Code of conduct

Participation in this project is governed by the
[Contributor Covenant](CODE_OF_CONDUCT.md). Be kind and constructive.
