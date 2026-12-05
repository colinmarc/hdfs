#!/usr/bin/env bats

load helper

TEST_DIR=/_test_cmd/admin

# Snapshot tests leave snapshottable directories behind; they must be
# disallowed (and their snapshots deleted) before the tree can be removed.
cleanup() {
  $HDFS deleteSnapshot $TEST_DIR/snap s1 >/dev/null 2>&1 || true
  $HDFS deleteSnapshot $TEST_DIR/snap s2 >/dev/null 2>&1 || true
  $HDFS disallowSnapshot $TEST_DIR/snap >/dev/null 2>&1 || true
  $HDFS rm -r -skipTrash $TEST_DIR >/dev/null 2>&1 || true
}

setup() {
  cleanup
  $HDFS mkdir -p $TEST_DIR
}

teardown() {
  cleanup
}

conf_default_address() {
  [ -n "$HADOOP_CONF_DIR" ] || return 1
  [ -f "$HADOOP_CONF_DIR/core-site.xml" ] || return 1
  grep -o 'hdfs://[^<]*' "$HADOOP_CONF_DIR/core-site.xml" | head -n 1 | sed 's#^hdfs://##'
}

@test "storagepolicies -listPolicies matches hadoop" {
  run bash -c "$HDFS storagepolicies -listPolicies > $BATS_TMPDIR/policies.ours"
  assert_success
  run bash -c "$HADOOP_HDFS storagepolicies -listPolicies > $BATS_TMPDIR/policies.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/policies.theirs" "$BATS_TMPDIR/policies.ours"
  assert_success
}

@test "storagepolicies -getStoragePolicy reports unspecified" {
  $HDFS touch $TEST_DIR/plain

  run bash -c "$HDFS storagepolicies -getStoragePolicy -path $TEST_DIR/plain > $BATS_TMPDIR/policy.ours"
  assert_success
  run bash -c "$HADOOP_HDFS storagepolicies -getStoragePolicy -path $TEST_DIR/plain > $BATS_TMPDIR/policy.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/policy.theirs" "$BATS_TMPDIR/policy.ours"
  assert_success
}

@test "ec -listPolicies matches hadoop" {
  run bash -c "$HDFS ec -listPolicies > $BATS_TMPDIR/ec.ours"
  assert_success
  run bash -c "$HADOOP_HDFS ec -listPolicies > $BATS_TMPDIR/ec.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/ec.theirs" "$BATS_TMPDIR/ec.ours"
  assert_success
}

@test "ec -listCodecs matches hadoop" {
  run bash -c "$HDFS ec -listCodecs | sort > $BATS_TMPDIR/codecs.ours"
  assert_success
  run bash -c "$HADOOP_HDFS ec -listCodecs | sort > $BATS_TMPDIR/codecs.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/codecs.theirs" "$BATS_TMPDIR/codecs.ours"
  assert_success
}

@test "ec -getPolicy reports unspecified for replicated files" {
  $HDFS touch $TEST_DIR/plain

  run $HDFS ec -getPolicy -path $TEST_DIR/plain
  assert_success
  assert_output "The erasure coding policy of $TEST_DIR/plain is unspecified"
}

@test "crypto -listZones matches hadoop" {
  if [ "$TRANSPARENT_ENCRYPTION" != "true" ]; then
    skip "cluster has no KMS"
  fi

  run bash -c "$HDFS crypto -listZones > $BATS_TMPDIR/zones.ours"
  assert_success
  run bash -c "$HADOOP_HDFS crypto -listZones > $BATS_TMPDIR/zones.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/zones.theirs" "$BATS_TMPDIR/zones.ours"
  assert_success

  run grep -c "^/_test/kms " "$BATS_TMPDIR/zones.ours"
  assert_success
  assert_output "1"
}

@test "dfsadmin -report prints cluster and datanode information" {
  run $HDFS dfsadmin -report
  assert_success
  assert_match "Configured Capacity: [0-9]+" "$output"
  assert_match "Replicated Blocks:" "$output"
  assert_match "Erasure Coded Block Groups:" "$output"
  assert_match "Live datanodes \([0-9]+\):" "$output"
  assert_match "Hostname: " "$output"
  assert_match "Decommission Status : Normal" "$output"
}

@test "dfsadmin -report -live omits the dead section" {
  run $HDFS dfsadmin -report -live
  assert_success
  assert_match "Live datanodes \([0-9]+\):" "$output"
  refute_match "Dead datanodes" "$output"
}

@test "haadmin -getServiceState queries the namenode" {
  address=$(conf_default_address)
  [ -n "$address" ] || skip "cannot read fs.defaultFS from HADOOP_CONF_DIR"

  run $HDFS haadmin -getServiceState "$address"
  if grep -q "dfs.ha.namenodes" "$HADOOP_CONF_DIR/hdfs-site.xml" 2>/dev/null; then
    assert_success
    assert_match "ACTIVE|STANDBY|OBSERVER|INITIALIZING" "$output"
  else
    # A non-HA namenode rejects getHAServiceState, matching Java's haadmin.
    assert_failure
    assert_match "getHAServiceState" "$output"
  fi
}

@test "snapshotDiff matches hadoop" {
  $HDFS mkdir -p $TEST_DIR/snap
  $HDFS allowSnapshot $TEST_DIR/snap
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/snap/a
  $HDFS createSnapshot $TEST_DIR/snap s1 >/dev/null

  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/snap/b
  $HDFS mv $TEST_DIR/snap/a $TEST_DIR/snap/c
  $HDFS createSnapshot $TEST_DIR/snap s2 >/dev/null

  run bash -c "$HDFS snapshotDiff $TEST_DIR/snap s1 s2 > $BATS_TMPDIR/diff.ours"
  assert_success
  run bash -c "$HADOOP_HDFS snapshotDiff $TEST_DIR/snap s1 s2 > $BATS_TMPDIR/diff.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/diff.theirs" "$BATS_TMPDIR/diff.ours"
  assert_success

  # "." is accepted for the current tree.
  run bash -c "$HDFS snapshotDiff $TEST_DIR/snap s1 . > $BATS_TMPDIR/diff-current.ours"
  assert_success
  run bash -c "$HADOOP_HDFS snapshotDiff $TEST_DIR/snap s1 . > $BATS_TMPDIR/diff-current.theirs"
  assert_success
  run diff -u "$BATS_TMPDIR/diff-current.theirs" "$BATS_TMPDIR/diff-current.ours"
  assert_success
}
