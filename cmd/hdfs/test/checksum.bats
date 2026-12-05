#!/usr/bin/env bats

load helper

setup() {
  $HDFS mkdir -p /_test_cmd/checksum/dir
}

@test "checksum matches hadoop fs" {
  expected=$($HADOOP_FS -checksum /_test/foo.txt)

  run $HDFS checksum /_test/foo.txt
  assert_success
  assert_output "$expected"
}

@test "checksum -v matches hadoop fs" {
  expected=$($HADOOP_FS -checksum -v /_test/foo.txt)

  run $HDFS checksum -v /_test/foo.txt
  assert_success
  assert_output "$expected"
}

@test "checksum of an empty file matches hadoop fs" {
  $HDFS touchz /_test_cmd/checksum/empty
  expected=$($HADOOP_FS -checksum /_test_cmd/checksum/empty)

  run $HDFS checksum /_test_cmd/checksum/empty
  assert_success
  assert_output "$expected"
}

@test "checksum nonexistent" {
  run $HDFS checksum /_test_cmd/nonexistent
  assert_failure
  assert_output <<OUT
open /_test_cmd/nonexistent: file does not exist
OUT
}

teardown() {
  $HDFS rm -r /_test_cmd/checksum
}
