# CLI parity plan (Hadoop 3.5 `hadoop fs`)

> Status: the P0 and P1 sections are implemented, with the exception of
> observer-node reads. P2 (erasure-coded data I/O) is still open.

This plan tracks the gap between the Go `hdfs` CLI and the Java
`hadoop fs` shell for the features targeted at Hadoop 3.x. Hadoop 2.x
compatibility is kept where it costs nothing; features that need 3.x
protocol fields degrade gracefully when the namenode does not send them.

## Guiding constraints

- Prefer the standard library. The only planned new dependency is
  `klauspost/reedsolomon` for erasure-coded reads (a later milestone).
- Do not break the existing public `hdfs` package API. New behavior is
  added through new methods/options; existing methods keep their contract.
- Root-package tests are cluster E2E tests. CLI behavior is tested with
  bats scripts under `cmd/hdfs/test/`, comparing against `hadoop fs`
  when the cluster has Hadoop available.

## P0 — script compatibility and correctness (this change)

### Global options

- `-D<key=value>` / `-D <key=value>`: overlay on the loaded Hadoop config.
- `-fs <uri>`: override `fs.defaultFS`.
- `-conf <file>`: load an extra Hadoop XML resource.
- Keep the per-namenode client cache keyed by the effective config.

### Output and behavior fixes

- `count -e`: print the actual erasure-coding policy (`Replicated` when
  none) instead of the literal `EC:`. Add `-x` (exclude snapshots) and
  `-s` (show snapshot counts).
- `df`: accept path arguments, print the real filesystem URI and the
  `Mounted on` column.
- `du`: print Java's three columns (size, space consumed with replicas,
  path), honor `-v` and `-x`, and only expand one level without `-s`.
- `touchz`: an existing zero-length file succeeds; a non-zero file fails.
- `checksum`: match `hadoop fs` output exactly
  (`<path>\t<algorithm>\t<hex>`) and add `-v` (`BlockSize=N`). The hex is
  the 28-byte `MD5MD5CRC32FileChecksum` serialization, not just the MD5
  digest.
- `ls`: add the replication and ACL (`+`) columns to long output, Java's
  date format, and the `-C`, `-d`, `-q`, `-S`, `-r`, `-e` options.
- `get`/`copyToLocal`: fail when the local destination exists unless `-f`
  is given; add `-p` and `-ignoreCrc`.

### Missing flags

- `put`/`copyFromLocal`/`moveFromLocal`: `-p`, `-d` (no-op; this client
  never creates a `_COPYING_` file), `-l` (lazy persist).
- `rm`: `-R`, `-skipTrash` (parsed; trash itself is a P1 item).
- `touch`: `-a`, `-m`, `-t yyyyMMdd:HHmmss`.
- `truncate`: `-w`, multiple paths and globs.
- `test`: `-r`, `-w` via the `checkAccess` RPC.
- `tail`: `-f`, `-s <milliseconds>`.
- `cat`: `-ignoreCrc`.
- `getmerge`: `-nl`, `-skip-empty-file`, multiple sources.
- `chmod`: symbolic modes (`u+x,g-w,o=r,+t`), in addition to octal.
- `cp`: `-p[topax]` selective preservation, `-d` no-op.

### Commands

- `concat <target> <src...>` (the `concat` RPC is already vendored).
- Deprecated aliases: `lsr`, `rmr`, `dus`.

### Reliability and safety

- Enable write-pipeline recovery by default in the CLI (`DatanodeRecovery`),
  with an escape hatch through `HDFS_DATANODE_RECOVERY=0`.
- Set a datanode idle read timeout (default 60s, configurable through
  `dfs.client.socket-timeout`) so a stalled datanode cannot hang the CLI.
- Fail fast, with a clear error, when opening, appending to, or creating
  files in erasure-coded directories. Reading EC files is a P2 milestone.

## P1 — trash, concurrency, admin surface (implemented)

- Trash subsystem: `fs.trash.interval`, `.Trash/Current`, checkpoints,
  `rm -skipTrash`, `rm -safely`, `expunge [-immediate]`. A non-zero
  `fs.trash.interval` reported by `getServerDefaults` overrides the local
  configuration, matching `Trash.moveToAppropriateTrash`. Trash inside
  encryption zones is not special-cased.
- `cp`/`get`/`put` `-t <threads>` and `-q <queue>`. Copies are bounded by a
  worker pool whose queue falls back to running the task in the caller when
  full, like `ThreadPoolExecutor.CallerRunsPolicy`. The namenode connection is
  still serialized; a connection pool remains a possible follow-up.
- `count -t <storage type>` via `getQuotaUsage`, with the Java client's
  per-type columns (only effective with `-q` or `-u`).
- Read-only admin commands built on already-vendored RPCs:
  `ec -listPolicies/-listCodecs/-getPolicy`, `crypto -listZones`,
  `snapshotDiff`, `dfsadmin -report` with `-live`/`-dead`/decommission and
  maintenance filters, `storagepolicies -listPolicies/-getStoragePolicy`, and
  `haadmin -getServiceState`.
- `allowSnapshot` and `disallowSnapshot` were added to support snapshot
  workflows.
- Namenode RPCs on a read-only whitelist are retried after transport errors
  (up to two additional attempts), so an HA failover does not fail a listing
  or a metadata read. Mutating calls are never retried.
- Remaining: observer-node reads. The client already fails over on
  `StandbyException`, but it does not implement `dfs.ha.allow.stale.reads` or
  observer-specific block location handling.

## P2 — erasure coding

- Read striped files: block groups, `blockIndices`, cell layout,
  per-internal-block reads, Reed-Solomon reconstruction, checksums.
  Requires `github.com/klauspost/reedsolomon` (pure Go).
- EC checksum (`OP_BLOCK_GROUP_CHECKSUM`) support.
- EC writes are out of scope unless there is a concrete requirement.

## Compatibility notes

- `checkAccess` is not available on every Hadoop 2.x namenode; `test -r/-w`
  returns an error when the RPC is unsupported.
- New `ContentSummary` fields (EC policy, snapshot counts) are optional in
  the wire protocol; 2.x namenodes that omit them degrade to `Replicated`
  and zero counts.
- `df`/`du` use `ContentSummary`, so they are slightly more RPC-heavy than
  the previous implementation; this matches what `hadoop fs` does.

## Test plan

- `cmd/hdfs/test/parity.bats`: config overrides, get/put flags, touch,
  truncate, test, tail -f, getmerge, chmod, cp -p, concat, aliases.
- Update `du.bats` and `checksum.bats` for the new output formats,
  comparing against `hadoop fs` rather than hard-coded values.
- Run `go build ./...`, `go vet ./...`, and the non-cluster package tests
  (`./hadoopconf ./internal/rpc ./internal/sasl ./internal/transfer`).
- The root package and bats suites require a live HDFS cluster; do not
  point them at the ambient production cluster described in the project
  memory.
