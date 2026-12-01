package transfer

import (
	"errors"
	"fmt"
)

// ErrWritePipelineFailed is a sentinel indicating that the write pipeline has
// failed and the BlockWriter can no longer be used. It is wrapped by
// *PipelineError, so callers should use errors.Is rather than direct equality.
//
// A failed BlockWriter must be discarded: any bytes already written to the
// current block may or may not have reached every replica, so continuing to
// write (or calling Close, which would ask the namenode to complete the file)
// can leave a truncated but "closed" file behind.
var ErrWritePipelineFailed = errors.New("write pipeline failed")

// PipelineError describes a write pipeline failure and carries enough context
// for a caller to decide how to recover: which datanode reported the problem,
// and the last packet sequence number acknowledged by the whole pipeline.
//
// PipelineIndex is the index into the pipeline of the datanode that reported
// the error, or -1 when the failure is local (a write error, a connection
// failure before any ack, etc). Seqno is the last *successfully* acknowledged
// packet seqno; 0 means no packet has been acknowledged yet.
type PipelineError struct {
	PipelineIndex int
	Seqno         int
	Err           error
}

func (e *PipelineError) Error() string {
	return fmt.Sprintf("write pipeline failed (datanode %d, last acked seqno %d): %v",
		e.PipelineIndex, e.Seqno, e.Err)
}

func (e *PipelineError) Unwrap() error { return e.Err }

// Is makes errors.Is(err, ErrWritePipelineFailed) succeed while still allowing
// errors.Is/errors.As to reach the underlying cause through Unwrap.
func (e *PipelineError) Is(target error) bool {
	return target == ErrWritePipelineFailed
}

// pipelineIndexFromError extracts the failing datanode index from an ack error.
// Anything else (network errors, write errors, unexpected responses) is local.
func pipelineIndexFromError(err error) int {
	var ae ackError
	if errors.As(err, &ae) {
		return ae.pipelineIndex
	}
	return -1
}
