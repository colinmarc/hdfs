#!/usr/bin/env bats

load helper

TEST_DIR=/_test_cmd/trash
USER_NAME=${HADOOP_USER_NAME:-$(id -un)}
TRASH="/user/$USER_NAME/.Trash"

setup() {
  $HDFS rm -r -skipTrash $TEST_DIR >/dev/null 2>&1 || true
  $HDFS rm -r -skipTrash "$TRASH" >/dev/null 2>&1 || true
  $HDFS mkdir -p $TEST_DIR
}

teardown() {
  $HDFS rm -r -skipTrash $TEST_DIR >/dev/null 2>&1 || true
  $HDFS rm -r -skipTrash "$TRASH" >/dev/null 2>&1 || true
}

@test "rm deletes directly when trash is disabled" {
  $HDFS touch $TEST_DIR/plain

  run $HDFS rm $TEST_DIR/plain
  assert_success
  assert_output "Deleted $TEST_DIR/plain"

  run $HDFS test -e "$TRASH/Current$TEST_DIR/plain"
  assert_failure
}

@test "rm moves a file to .Trash/Current when trash is enabled" {
  $HDFS touch $TEST_DIR/trashed

  run $HDFS -Dfs.trash.interval=1440 rm $TEST_DIR/trashed
  assert_success
  assert_output ""

  run $HDFS test -e $TEST_DIR/trashed
  assert_failure

  trashed="$TRASH/Current$TEST_DIR/trashed"
  run $HDFS test -e "$trashed"
  assert_success

  # The file can be restored with a plain rename.
  run $HDFS -Dfs.trash.interval=1440 mv "$trashed" $TEST_DIR/trashed
  assert_success
  run $HDFS test -e $TEST_DIR/trashed
  assert_success
}

@test "rm -f still uses the trash" {
  $HDFS touch $TEST_DIR/force

  run $HDFS -Dfs.trash.interval=1440 rm -f $TEST_DIR/force
  assert_success
  assert_output ""

  run $HDFS test -e "$TRASH/Current$TEST_DIR/force"
  assert_success
}

@test "rm -skipTrash bypasses the trash" {
  $HDFS touch $TEST_DIR/skip

  run $HDFS -Dfs.trash.interval=1440 rm -skipTrash $TEST_DIR/skip
  assert_success
  assert_output "Deleted $TEST_DIR/skip"

  run $HDFS test -e "$TRASH/Current$TEST_DIR/skip"
  assert_failure
}

@test "rm -r moves a directory into the trash with its full path" {
  $HDFS mkdir -p $TEST_DIR/dir/sub
  $HDFS touch $TEST_DIR/dir/sub/f

  run $HDFS -Dfs.trash.interval=1440 rm -r $TEST_DIR/dir
  assert_success

  run $HDFS test -e "$TRASH/Current$TEST_DIR/dir/sub/f"
  assert_success
}

@test "rm of a path already inside the trash deletes it permanently" {
  $HDFS touch $TEST_DIR/inner
  $HDFS -Dfs.trash.interval=1440 rm $TEST_DIR/inner
  trashed="$TRASH/Current$TEST_DIR/inner"

  run $HDFS -Dfs.trash.interval=1440 rm "$trashed"
  assert_success

  run $HDFS test -e "$trashed"
  assert_failure
}

@test "expunge checkpoints the current trash" {
  $HDFS touch $TEST_DIR/checkpointed
  $HDFS -Dfs.trash.interval=1440 rm $TEST_DIR/checkpointed

  run $HDFS -Dfs.trash.interval=1440 expunge
  assert_success

  run $HDFS test -e "$TRASH/Current"
  assert_failure

  listing=$($HDFS ls "$TRASH")
  assert_match '^[0-9]{12}$' "$(echo "$listing" | awk '{print $NF}' | head -n 1)"
}

@test "expunge -immediate empties the trash" {
  $HDFS touch $TEST_DIR/immediate
  $HDFS -Dfs.trash.interval=1440 rm $TEST_DIR/immediate

  run $HDFS -Dfs.trash.interval=1440 expunge -immediate
  assert_success

  listing=$($HDFS ls "$TRASH" 2>/dev/null)
  refute_match '[0-9]{12}' "$listing"
  run $HDFS test -e "$TRASH/Current"
  assert_failure
}

@test "rm -safely asks before deleting more files than the limit" {
  echo a > "$BATS_TMPDIR/safe-a"
  echo b > "$BATS_TMPDIR/safe-b"
  $HDFS mkdir -p $TEST_DIR/safe
  $HDFS put -f "$BATS_TMPDIR/safe-a" $TEST_DIR/safe/a
  $HDFS put -f "$BATS_TMPDIR/safe-b" $TEST_DIR/safe/b

  run bash -c "printf 'n\n' | $HDFS -Dhadoop.shell.safely.delete.limit.num.files=1 rm -r -safely $TEST_DIR/safe"
  assert_success
  run $HDFS test -e $TEST_DIR/safe
  assert_success

  run bash -c "printf 'y\n' | $HDFS -Dhadoop.shell.safely.delete.limit.num.files=1 rm -r -safely $TEST_DIR/safe"
  assert_success
  run $HDFS test -e $TEST_DIR/safe
  assert_failure
}
