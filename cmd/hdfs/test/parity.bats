#!/usr/bin/env bats

load helper

TEST_DIR=/_test_cmd/parity
LOCAL_DIR="$BATS_TMPDIR/parity"

setup() {
  $HDFS rm -r $TEST_DIR >/dev/null 2>&1 || true
  $HDFS mkdir -p $TEST_DIR
  rm -rf "$LOCAL_DIR"
  mkdir -p "$LOCAL_DIR"
}

teardown() {
  $HDFS rm -r $TEST_DIR >/dev/null 2>&1 || true
  rm -rf "$LOCAL_DIR"
}

# Read fs.defaultFS from the cluster configuration without depending on
# `hadoop getconf` being available in every distribution.
conf_default_fs() {
  [ -n "$HADOOP_CONF_DIR" ] || return 1
  [ -f "$HADOOP_CONF_DIR/core-site.xml" ] || return 1
  grep -o 'hdfs://[^<]*' "$HADOOP_CONF_DIR/core-site.xml" | head -n 1
}

# ---------------------------------------------------------------------------
# Global options
# ---------------------------------------------------------------------------

@test "-D overrides fs.defaultFS" {
  default_fs=$(conf_default_fs)
  [ -n "$default_fs" ] || skip "cannot read fs.defaultFS from HADOOP_CONF_DIR"

  # The override must be used, otherwise this would reach the real cluster.
  run $HDFS -Dfs.defaultFS=hdfs://127.0.0.1:1 ls /
  assert_failure
  assert_match "127.0.0.1:1" "$output"

  run $HDFS -Dfs.defaultFS="$default_fs" ls /
  assert_success
}

@test "-fs overrides fs.defaultFS" {
  default_fs=$(conf_default_fs)
  [ -n "$default_fs" ] || skip "cannot read fs.defaultFS from HADOOP_CONF_DIR"

  run $HDFS -fs hdfs://127.0.0.1:1 ls /
  assert_failure
  assert_match "127.0.0.1:1" "$output"

  run $HDFS -fs "$default_fs" ls /
  assert_success
}

@test "-conf loads an additional configuration file" {
  default_fs=$(conf_default_fs)
  [ -n "$default_fs" ] || skip "cannot read fs.defaultFS from HADOOP_CONF_DIR"

  cat > "$LOCAL_DIR/bad.xml" <<EOF
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:1</value></property>
</configuration>
EOF

  run $HDFS -conf "$LOCAL_DIR/bad.xml" ls /
  assert_failure
  assert_match "127.0.0.1:1" "$output"

  cat > "$LOCAL_DIR/good.xml" <<EOF
<configuration>
  <property><name>fs.defaultFS</name><value>$default_fs</value></property>
</configuration>
EOF

  run $HDFS -conf "$LOCAL_DIR/good.xml" ls /
  assert_success
}

# ---------------------------------------------------------------------------
# get / put
# ---------------------------------------------------------------------------

@test "get refuses to overwrite without -f" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/get-src
  echo "old" > "$LOCAL_DIR/get-dst"

  run $HDFS get $TEST_DIR/get-src "$LOCAL_DIR/get-dst"
  assert_failure

  run $HDFS get -f $TEST_DIR/get-src "$LOCAL_DIR/get-dst"
  assert_success

  run cmp $ROOT_TEST_DIR/testdata/foo.txt "$LOCAL_DIR/get-dst"
  assert_success
}

@test "get -p preserves mode" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/get-p
  $HDFS chmod 640 $TEST_DIR/get-p

  run $HDFS get -p $TEST_DIR/get-p "$LOCAL_DIR/get-p"
  assert_success

  run stat -c '%a' "$LOCAL_DIR/get-p"
  assert_output "640"
}

@test "get -ignoreCrc is accepted" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/get-crc

  run $HDFS get -ignoreCrc $TEST_DIR/get-crc "$LOCAL_DIR/get-crc"
  assert_success
  run cmp $ROOT_TEST_DIR/testdata/foo.txt "$LOCAL_DIR/get-crc"
  assert_success
}

@test "put -p preserves mode" {
  cp $ROOT_TEST_DIR/testdata/foo.txt "$LOCAL_DIR/put-p"
  chmod 640 "$LOCAL_DIR/put-p"

  run $HDFS put -p "$LOCAL_DIR/put-p" $TEST_DIR/put-p
  assert_success

  run $HDFS stat '%a' $TEST_DIR/put-p
  assert_output "640"
}

@test "put -d is accepted and works" {
  run $HDFS put -d $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/put-d
  assert_success

  run $HDFS cat $TEST_DIR/put-d
  assert_output "bar"
}

# ---------------------------------------------------------------------------
# rm / touch / truncate
# ---------------------------------------------------------------------------

@test "rm -R removes a non-empty directory" {
  $HDFS mkdir -p $TEST_DIR/rm/sub
  $HDFS touch $TEST_DIR/rm/sub/f

  run $HDFS rm -R $TEST_DIR/rm
  assert_success

  run $HDFS test -e $TEST_DIR/rm
  assert_failure
}

@test "rm -skipTrash is accepted" {
  $HDFS touch $TEST_DIR/rm-skip

  run $HDFS rm -skipTrash $TEST_DIR/rm-skip
  assert_success
}

@test "touch -m -t sets the modification time" {
  $HDFS touch $TEST_DIR/touch-t
  expected=$(( $(date -d '2020-01-02 03:04:05' +%s) * 1000 ))

  run $HDFS touch -m -t 20200102:030405 $TEST_DIR/touch-t
  assert_success

  run $HDFS stat '%Y' $TEST_DIR/touch-t
  assert_output "$expected"
}

@test "touch -a is accepted" {
  $HDFS touch $TEST_DIR/touch-a
  run $HDFS touch -a $TEST_DIR/touch-a
  assert_success
}

@test "truncate -w truncates and waits" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/truncate-w

  run $HDFS truncate -w 2 $TEST_DIR/truncate-w
  assert_success

  run $HDFS cat $TEST_DIR/truncate-w
  assert_output "ba"
}

@test "truncate supports multiple paths" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/truncate-a
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/truncate-b

  run $HDFS truncate 0 $TEST_DIR/truncate-a $TEST_DIR/truncate-b
  assert_success

  run $HDFS stat '%b' $TEST_DIR/truncate-a
  assert_output "0"
  run $HDFS stat '%b' $TEST_DIR/truncate-b
  assert_output "0"
}

# ---------------------------------------------------------------------------
# test -r/-w
# ---------------------------------------------------------------------------

@test "test -r and -w" {
  $HDFS touch $TEST_DIR/access
  $HDFS chmod 600 $TEST_DIR/access

  run $HDFS test -r $TEST_DIR/access
  assert_success
  run $HDFS test -w $TEST_DIR/access
  assert_success

  # The CI cluster runs as the namenode's filesystem owner, which is a
  # superuser, so a chmod-based negative check would not be meaningful.
  # Missing paths still exercise the failure path.
  run $HDFS test -r $TEST_DIR/does-not-exist
  assert_failure
  run $HDFS test -w $TEST_DIR/does-not-exist
  assert_failure
}

# ---------------------------------------------------------------------------
# tail -f
# ---------------------------------------------------------------------------

@test "tail -f follows appended data" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/tail-f
  printf 'appended\n' > "$LOCAL_DIR/tail-append"

  $HDFS tail -f -s 100 $TEST_DIR/tail-f > "$LOCAL_DIR/tail-out" &
  tail_pid=$!
  sleep 1
  $HDFS appendToFile "$LOCAL_DIR/tail-append" $TEST_DIR/tail-f
  sleep 1
  kill "$tail_pid" >/dev/null 2>&1 || true
  wait "$tail_pid" >/dev/null 2>&1 || true

  run cat "$LOCAL_DIR/tail-out"
  assert_success
  assert_match "bar" "$output"
  assert_match "appended" "$output"
}

# ---------------------------------------------------------------------------
# getmerge
# ---------------------------------------------------------------------------

@test "getmerge -nl -skip-empty-file" {
  $HDFS mkdir -p $TEST_DIR/merge
  printf 'one' > "$LOCAL_DIR/one"
  printf 'two' > "$LOCAL_DIR/two"
  $HDFS put "$LOCAL_DIR/one" $TEST_DIR/merge/1
  $HDFS touchz $TEST_DIR/merge/2
  $HDFS put "$LOCAL_DIR/two" $TEST_DIR/merge/3

  run $HDFS getmerge -nl -skip-empty-file $TEST_DIR/merge "$LOCAL_DIR/merged"
  assert_success

  printf 'one\ntwo\n' > "$LOCAL_DIR/expected"
  run cmp "$LOCAL_DIR/merged" "$LOCAL_DIR/expected"
  assert_success
}

@test "getmerge accepts multiple source files" {
  printf 'one' > "$LOCAL_DIR/one"
  printf 'two' > "$LOCAL_DIR/two"
  $HDFS put "$LOCAL_DIR/one" $TEST_DIR/merge-a
  $HDFS put "$LOCAL_DIR/two" $TEST_DIR/merge-b

  run $HDFS getmerge -nl $TEST_DIR/merge-a $TEST_DIR/merge-b "$LOCAL_DIR/merged2"
  assert_success

  printf 'one\ntwo\n' > "$LOCAL_DIR/expected2"
  run cmp "$LOCAL_DIR/merged2" "$LOCAL_DIR/expected2"
  assert_success
}

# ---------------------------------------------------------------------------
# chmod symbolic modes
# ---------------------------------------------------------------------------

@test "chmod symbolic modes" {
  $HDFS touch $TEST_DIR/chmod
  $HDFS chmod 644 $TEST_DIR/chmod

  run $HDFS chmod u+x $TEST_DIR/chmod
  assert_success
  run $HDFS stat '%a' $TEST_DIR/chmod
  assert_output "744"

  run $HDFS chmod g-w,o= $TEST_DIR/chmod
  assert_success
  run $HDFS stat '%a' $TEST_DIR/chmod
  assert_output "740"
}

# ---------------------------------------------------------------------------
# cp -p[topax]
# ---------------------------------------------------------------------------

@test "cp -p copies permissions and timestamps" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/cp-src
  $HDFS chmod 640 $TEST_DIR/cp-src
  src_mtime=$($HDFS stat '%Y' $TEST_DIR/cp-src)

  run $HDFS cp -p $TEST_DIR/cp-src $TEST_DIR/cp-dst
  assert_success

  run $HDFS stat '%a' $TEST_DIR/cp-dst
  assert_output "640"
  run $HDFS stat '%Y' $TEST_DIR/cp-dst
  assert_output "$src_mtime"
}

@test "cp -px copies extended attributes" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/cp-x-src
  $HDFS setfattr -n user.parity -v yes $TEST_DIR/cp-x-src

  run $HDFS cp -px $TEST_DIR/cp-x-src $TEST_DIR/cp-x-dst
  assert_success

  run $HDFS getfattr -n user.parity -e text $TEST_DIR/cp-x-dst
  assert_success
  assert_match "user.parity=\"yes\"" "$output"
}

# ---------------------------------------------------------------------------
# concat and aliases
# ---------------------------------------------------------------------------

@test "concat merges files" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/concat-target
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/concat-a
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/concat-b

  run $HDFS concat $TEST_DIR/concat-target $TEST_DIR/concat-a $TEST_DIR/concat-b
  assert_success

  run $HDFS cat $TEST_DIR/concat-target
  assert_output <<OUT
bar
bar
bar
OUT

  run $HDFS test -e $TEST_DIR/concat-a
  assert_failure
}

@test "lsr, rmr and dus aliases" {
  $HDFS mkdir -p $TEST_DIR/alias/sub
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/alias/sub/f

  run $HDFS lsr $TEST_DIR/alias
  assert_success
  assert_match "$TEST_DIR/alias/sub" "$output"

  run $HDFS dus $TEST_DIR/alias/sub
  assert_success
  assert_match "$TEST_DIR/alias/sub" "$output"

  run $HDFS rmr $TEST_DIR/alias
  assert_success
  run $HDFS test -e $TEST_DIR/alias
  assert_failure
}

# ---------------------------------------------------------------------------
# ls / count / df output
# ---------------------------------------------------------------------------

@test "ls long output includes replication and EC policy" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/ls-long

  replication=$($HDFS stat '%r' $TEST_DIR/ls-long)
  run $HDFS ls -l $TEST_DIR
  assert_success
  # mode, replication, owner, group, size, date, time, name
  assert_match "^-rw" "$output"
  assert_equal "$replication" "$(echo "$output" | awk '{print $2}')"

  run $HDFS ls -e $TEST_DIR
  assert_success
  assert_match "Replicated" "$output"
}

@test "ls -C prints paths and -d treats directories as files" {
  $HDFS mkdir -p $TEST_DIR/ls-c
  $HDFS touch $TEST_DIR/ls-c/f

  run $HDFS ls -C $TEST_DIR/ls-c
  assert_output "$TEST_DIR/ls-c/f"

  run $HDFS ls -d $TEST_DIR/ls-c
  assert_output "$TEST_DIR/ls-c"
}

@test "count -e prints the policy name" {
  $HDFS touch $TEST_DIR/count-e

  run $HDFS count -e -v $TEST_DIR/count-e
  assert_success
  assert_match "ERASURECODING_POLICY" "$output"
  assert_match "Replicated" "$output"
  refute_match "EC:" "$output"
}

@test "df accepts a path and prints the filesystem URI" {
  run $HDFS df -h "$TEST_DIR"
  assert_success
  assert_match "Mounted on" "$output"
  assert_match "hdfs://" "$output"
}

@test "count -q -t matches hadoop" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/count-t

  # Hadoop 3.4 widened the storage type columns (14/18 vs 13/17); compare the
  # fields rather than their exact alignment.
  run bash -c "$HDFS count -q -t DISK $TEST_DIR | tr -s ' ' > $BATS_TMPDIR/count-t.ours"
  assert_success
  run bash -c "$HADOOP_FS -count -q -t DISK $TEST_DIR | tr -s ' ' > $BATS_TMPDIR/count-t.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/count-t.theirs" "$BATS_TMPDIR/count-t.ours"
  assert_success
}

@test "count -u -t -v matches hadoop" {
  $HDFS put $ROOT_TEST_DIR/testdata/foo.txt $TEST_DIR/count-t

  run bash -c "$HDFS count -u -t DISK,SSD -v $TEST_DIR | tr -s ' ' > $BATS_TMPDIR/count-u.ours"
  assert_success
  run bash -c "$HADOOP_FS -count -u -t DISK,SSD -v $TEST_DIR | tr -s ' ' > $BATS_TMPDIR/count-u.theirs"
  assert_success

  run diff -u "$BATS_TMPDIR/count-u.theirs" "$BATS_TMPDIR/count-u.ours"
  assert_success
}
