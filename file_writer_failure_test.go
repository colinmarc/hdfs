package hdfs

import (
	"errors"
	"os"
	"testing"

	"github.com/colinmarc/hdfs/v2/internal/transfer"
)

// These tests deliberately leave FileWriter.client nil. Any code path that
// tried to reach the namenode would panic, which is exactly what we want to
// catch: after a pipeline failure, Write/Flush/Close must fail locally and
// Close must never ask the namenode to complete the file.

func TestFileWriterFailsFastAfterPipelineFailure(t *testing.T) {
	pe := &transfer.PipelineError{
		PipelineIndex: 1,
		Seqno:         2,
		Err:           errors.New("ack error"),
	}
	f := &FileWriter{name: "/_test/failed", failure: pe}

	if _, err := f.Write([]byte("abc")); !IsErrWritePipelineFailed(err) {
		t.Fatalf("Write error = %v, want a pipeline failure", err)
	}
	if err := f.Flush(); !IsErrWritePipelineFailed(err) {
		t.Fatalf("Flush error = %v, want a pipeline failure", err)
	}
	if err := f.Close(); !IsErrWritePipelineFailed(err) {
		t.Fatalf("Close error = %v, want a pipeline failure", err)
	}

	// The caller should still be able to reach the rich error.
	var got *transfer.PipelineError
	if !errors.As(f.failure, &got) {
		t.Fatalf("failure is %T, want *transfer.PipelineError", f.failure)
	}
	if got.PipelineIndex != 1 || got.Seqno != 2 {
		t.Errorf("PipelineError = %+v, want index 1 / seqno 2", got)
	}
}

func TestFileWriterRecordsPipelineFailure(t *testing.T) {
	f := &FileWriter{name: "/_test/record"}
	pe := &transfer.PipelineError{Err: errors.New("boom")}

	if err := f.recordFailure(pe); !errors.Is(err, transfer.ErrWritePipelineFailed) {
		t.Fatalf("recordFailure returned %v", err)
	}
	if f.failure != pe {
		t.Errorf("failure was not recorded")
	}

	// A non-pipeline error must not poison the writer.
	other := &FileWriter{name: "/_test/other"}
	if err := other.recordFailure(errors.New("temporary")); err == nil {
		t.Fatal("recordFailure swallowed the error")
	}
	if other.failure != nil {
		t.Errorf("non-pipeline error was recorded as a failure")
	}
}

func TestAbandonWithoutInFlightBlock(t *testing.T) {
	f := &FileWriter{name: "/_test/abandon"}

	if err := f.Abandon(); err == nil {
		t.Fatal("Abandon() = nil, want an error when no block is in flight")
	}
}

func TestFileWriterIsUnusableAfterAbandon(t *testing.T) {
	f := &FileWriter{name: "/_test/abandoned", abandoned: true}

	if _, err := f.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Write error = %v, want os.ErrClosed", err)
	}
	if err := f.Flush(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Flush error = %v, want os.ErrClosed", err)
	}
	if err := f.Close(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Close error = %v, want os.ErrClosed", err)
	}
	if err := f.Abandon(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("second Abandon error = %v, want os.ErrClosed", err)
	}
}
