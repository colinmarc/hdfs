#!/usr/bin/env bats

load helper

setup() {
  $HDFS mkdir -p /_test_cmd/du/dir1
  $HDFS mkdir -p /_test_cmd/du/dir2
  $HDFS mkdir -p /_test_cmd/du/dir3
  $HADOOP_FS -cp hdfs://$HADOOP_NAMENODE/_test/foo.txt hdfs://$HADOOP_NAMENODE/_test_cmd/du/dir1/foo1.txt
}

@test "du file matches hadoop fs" {
  run bash -c "$HDFS du /_test/foo.txt | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  ours="$output"

  run bash -c "$HADOOP_FS -du /_test/foo.txt | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  assert_equal "$output" "$ours"
}

@test "du dir matches hadoop fs (one level deep)" {
  run bash -c "$HDFS du /_test_cmd/du/dir1 | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  ours="$output"

  run bash -c "$HADOOP_FS -du /_test_cmd/du/dir1 | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  assert_equal "$output" "$ours"
}

@test "du summary matches hadoop fs" {
  run bash -c "$HDFS du -s /_test_cmd/du/dir1 | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  ours="$output"

  run bash -c "$HADOOP_FS -du -s /_test_cmd/du/dir1 | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  assert_equal "$output" "$ours"
}

@test "du -h shows human readable columns" {
  run $HDFS du -h /_test/foo.txt
  assert_success
  # 4 bytes of data, followed by the replicated size, followed by the path.
  assert_match "^4B +[0-9.]+[BKMGT]? +/_test/foo.txt$" "$output"
}

@test "du -v shows a header line" {
  run $HDFS du -v /_test/foo.txt
  assert_success
  assert_match "^SIZE +DISK_SPACE_CONSUMED_WITH_ALL_REPLICAS +FULL_PATH_NAME" "$output"
}

@test "du -x excludes snapshot data" {
  run bash -c "$HDFS du -x /_test_cmd/du/dir1 | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  ours="$output"

  run bash -c "$HADOOP_FS -du -x /_test_cmd/du/dir1 | awk '{ print \$1, \$2, \$3 }'"
  assert_success
  assert_equal "$output" "$ours"
}

@test "du nonexistent" {
  run $HDFS du /_test_cmd/nonexistent
  assert_failure
  assert_output <<OUT
stat /_test_cmd/nonexistent: file does not exist
OUT
}

teardown() {
  $HDFS rm -r /_test_cmd/du
}
