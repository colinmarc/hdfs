#!/usr/bin/env bats

load helper

TEST_DIR=/_test_cmd/copy
LOCAL_DIR="$BATS_TMPDIR/copy"

setup() {
  $HDFS rm -r -skipTrash $TEST_DIR >/dev/null 2>&1 || true
  $HDFS mkdir -p $TEST_DIR
  rm -rf "$LOCAL_DIR"
  mkdir -p "$LOCAL_DIR/tree/sub1" "$LOCAL_DIR/tree/sub2" "$LOCAL_DIR/tree/sub3"
  for i in 1 2 3 4 5 6 7 8; do
    echo "file-$i" > "$LOCAL_DIR/tree/sub$(((i - 1) % 3 + 1))/f$i"
  done
  chmod 640 "$LOCAL_DIR/tree/sub1/f1"
}

teardown() {
  $HDFS rm -r -skipTrash $TEST_DIR >/dev/null 2>&1 || true
  rm -rf "$LOCAL_DIR"
}

@test "put -t copies a directory tree concurrently" {
  run $HDFS put -t 4 -q 2 "$LOCAL_DIR/tree" $TEST_DIR/tree
  assert_success

  for i in 1 2 3 4 5 6 7 8; do
    dir="sub$(((i - 1) % 3 + 1))"
    run $HDFS cat "$TEST_DIR/tree/$dir/f$i"
    assert_success
    assert_output "file-$i"
  done
}

@test "put -t -p preserves permissions" {
  run $HDFS put -t 3 -p "$LOCAL_DIR/tree" $TEST_DIR/tree-p
  assert_success

  run $HDFS stat '%a' $TEST_DIR/tree-p/sub1/f1
  assert_output "640"
}

@test "put -t 0 is treated as one thread" {
  run $HDFS put -t 0 "$LOCAL_DIR/tree" $TEST_DIR/tree-zero
  assert_success

  run $HDFS cat $TEST_DIR/tree-zero/sub1/f1
  assert_output "file-1"
}

@test "get -t downloads a tree concurrently" {
  $HDFS put "$LOCAL_DIR/tree" $TEST_DIR/tree-get

  run $HDFS get -t 4 -q 2 $TEST_DIR/tree-get "$LOCAL_DIR/back"
  assert_success

  for i in 1 2 3 4 5 6 7 8; do
    dir="sub$(((i - 1) % 3 + 1))"
    run cmp "$LOCAL_DIR/tree/$dir/f$i" "$LOCAL_DIR/back/$dir/f$i"
    assert_success
  done
}

@test "cp -t copies a tree concurrently" {
  $HDFS put "$LOCAL_DIR/tree" $TEST_DIR/tree-cp

  run $HDFS cp -t 4 -q 2 $TEST_DIR/tree-cp $TEST_DIR/tree-copied
  assert_success

  for i in 1 2 3 4 5 6 7 8; do
    dir="sub$(((i - 1) % 3 + 1))"
    run $HDFS cat "$TEST_DIR/tree-copied/$dir/f$i"
    assert_success
    assert_output "file-$i"
  done
}
