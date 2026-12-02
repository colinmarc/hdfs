package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

var ErrEndOfBlock = errors.New("end of block")

// BlockWriter implements io.WriteCloser for writing a block to a datanode.
// Given a block location, it handles pipeline construction and failures,
// including communicating with the namenode if need be.
type BlockWriter struct {
	// ClientName is the unique ID used by the NamenodeConnection to initialize
	// the block.
	ClientName string
	// Block is the block location provided by the namenode.
	Block *hdfs.LocatedBlockProto
	// BlockSize is the target size of the new block (or the existing one, if
	// appending). The represents the configured value, not the actual number
	// of bytes currently in the block.
	BlockSize int64
	// Offset is the current write offset in the block.
	Offset int64
	// Append indicates whether this is an append operation on an existing block.
	Append bool
	// UseDatanodeHostname indicates whether the datanodes will be connected to
	// via hostname (if true) or IP address (if false).
	UseDatanodeHostname bool
	// DialFunc is used to connect to the datanodes. If nil, then
	// (&net.Dialer{}).DialContext is used.
	DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// Recover enables best-effort pipeline recovery: when a datanode in the
	// pipeline fails mid-write, the writer drops it, reconnects to the
	// surviving datanodes with the STREAMING_RECOVERY stage, replays the
	// packets that were never acknowledged, and continues. Without it, the
	// first pipeline failure makes the writer permanently unusable.
	Recover bool
	// RecoveryStampFunc, used when Recover is set, obtains a fresh generation
	// stamp (and block token) for the block before a recovery handshake — the
	// equivalent of the namenode RPC the Java client makes before pipeline
	// recovery. It receives the block's current identity and returns the
	// updated LocatedBlock. If nil, recovery proceeds with the existing
	// generation stamp, which real datanodes may reject.
	RecoveryStampFunc func(*hdfs.ExtendedBlockProto) (*hdfs.LocatedBlockProto, error)

	conn     net.Conn
	deadline time.Time
	stream   *blockWriteStream
	closed   bool

	// pipeline is the current, mutable set of datanodes, in pipeline order.
	// It starts as a copy of Block.GetLocs() and loses the failed node on
	// every recovery.
	pipeline []*hdfs.DatanodeInfoProto
	// recovering is set while establishing a recovery connection, so the
	// handshake carries the RECOVERY stage.
	recovering bool

	// Once a write/ack failure makes the pipeline unusable (either because
	// Recover is unset, or because recovery itself failed), failed is set and
	// failure holds the *PipelineError returned by every subsequent call.
	failed  bool
	failure error
}

// SetDeadline sets the deadline for future Write, Flush, and Close calls. A
// zero value for t means those calls will not time out.
func (bw *BlockWriter) SetDeadline(t time.Time) error {
	bw.deadline = t
	if bw.conn != nil {
		return bw.conn.SetDeadline(t)
	}

	// Return the error at connection time.
	return nil
}

// Write implements io.Writer.
//
// By default, BlockWriter cannot recover a failed write pipeline: once Write,
// Flush or Close returns an error wrapping ErrWritePipelineFailed, the writer
// is permanently unusable and must be discarded. In particular the caller must
// not ask the namenode to complete the file: the last block is only partially
// replicated, and closing it would leave a truncated file that looks healthy.
// Use FileWriter.Abandon (or remove the file) instead.
//
// With Recover set, a failed datanode is dropped from the pipeline instead,
// the remaining datanodes are reconnected with the STREAMING_RECOVERY stage,
// and unacknowledged packets are replayed, so the write continues.
func (bw *BlockWriter) Write(b []byte) (int, error) {
	if bw.failed {
		return 0, bw.failure
	}

	var blockFull bool
	if bw.Offset >= bw.BlockSize {
		return 0, ErrEndOfBlock
	} else if (bw.Offset + int64(len(b))) > bw.BlockSize {
		blockFull = true
		b = b[:bw.BlockSize-bw.Offset]
	}

	if bw.stream == nil {
		// TODO: on failure, set up a recovery pipeline instead of giving up.
		if err := bw.connectNext(); err != nil {
			if !bw.recoverOrKeepFailure(err) {
				return 0, bw.fail(err)
			}
		}
	}

	n, err := bw.stream.Write(b)
	bw.Offset += int64(n)
	if err != nil && bw.recoverOrKeepFailure(err) {
		if n < len(b) {
			// Nothing (or not everything) made it into the recovered stream's
			// buffers, so the remainder must be written again.
			n, err = bw.stream.Write(b[n:])
			bw.Offset += int64(n)
		} else {
			// All of b is preserved in the recovered stream (either queued in
			// unacked packets waiting for replay, or in the write buffer).
			err = nil
		}
	}

	if err != nil {
		return n, bw.fail(err)
	}

	if blockFull {
		return len(b), ErrEndOfBlock
	}

	return len(b), nil
}

// recoverOrKeepFailure attempts pipeline recovery when it is enabled, and
// reports whether the writer may carry on. When recovery is disabled or fails,
// it returns false and the caller must fail the writer.
func (bw *BlockWriter) recoverOrKeepFailure(failErr error) bool {
	if !bw.Recover || bw.failed {
		return false
	}

	return bw.recoverPipeline(failErr) == nil
}

// recoverPipeline rebuilds the write pipeline without the datanode that
// failed: it snapshots the unacknowledged state of the dead stream, drops the
// failed node, obtains a fresh generation stamp, reconnects to the surviving
// datanodes with the recovery stage, and replays the unacknowledged packets.
// If anything goes wrong, the writer must be failed permanently by the caller.
func (bw *BlockWriter) recoverPipeline(failErr error) error {
	nodes := bw.pipelineNodes()
	failedIdx := pipelineIndexFromError(failErr)
	if failedIdx < 0 || failedIdx >= len(nodes) {
		// A local error (write failure, connection failure) means the datanode
		// we're connected to — the head of the pipeline.
		failedIdx = 0
	}

	// Snapshot the unacknowledged state before tearing anything down: the
	// handshake needs the acknowledged offset (MinBytesRcvd), and the
	// successor stream needs the packets and buffered bytes to replay.
	var buf []byte
	var unacked []outboundPacket
	var ackedOffset int64
	if bw.stream != nil {
		buf, unacked, ackedOffset = bw.stream.recoverySnapshot()
		bw.stream = nil
	}
	if bw.conn != nil {
		_ = bw.conn.Close()
		bw.conn = nil
	}

	// Drop the failed datanode, keeping the rest in pipeline order (a
	// downstream node is still reachable through the new head).
	if len(nodes) <= 1 {
		return failErr
	}

	survivors := make([]*hdfs.DatanodeInfoProto, 0, len(nodes)-1)
	survivors = append(survivors, nodes[:failedIdx]...)
	survivors = append(survivors, nodes[failedIdx+1:]...)
	bw.pipeline = survivors

	// Ask for a fresh generation stamp, like the Java client does before
	// pipeline recovery.
	if bw.RecoveryStampFunc != nil {
		located, err := bw.RecoveryStampFunc(bw.Block.GetB())
		if err != nil {
			return err
		}
		bw.Block = located
	}

	bw.recovering = true
	err := bw.connectNextWith(ackedOffset, bw.Offset)
	bw.recovering = false
	if err != nil {
		return err
	}

	if err := bw.stream.replay(unacked, buf, ackedOffset); err != nil {
		return err
	}

	// Resync the writer's offset with the rebuilt stream.
	bw.Offset = bw.stream.offset + int64(len(buf))
	return nil
}

// Abort stops the writer immediately, discarding any buffered data and without
// sending the final packet. The block is left incomplete on the datanodes; the
// caller must arrange for the namenode to abandon or recover it. Abort is
// idempotent and leaves the writer permanently unusable.
func (bw *BlockWriter) Abort() {
	if bw.failed {
		return
	}
	bw.failed = true
	bw.closed = true

	err := errors.New("block abandoned")
	if bw.stream != nil {
		_ = bw.stream.abort(err)
		bw.stream = nil
	}
	if bw.conn != nil {
		_ = bw.conn.Close()
		bw.conn = nil
	}

	bw.failure = &PipelineError{PipelineIndex: -1, Err: err}
}

// fail marks the writer unusable, wraps the cause in a *PipelineError, and
// tears the stream down so the heartbeat and ack goroutines cannot leak when
// the caller abandons the writer without calling Close.
func (bw *BlockWriter) fail(err error) error {
	if bw.failed {
		return bw.failure
	}
	bw.failed = true

	seqno := 0
	if bw.stream != nil {
		seqno = bw.stream.getLastAckedSeqno()
		_ = bw.stream.abort(err)
		bw.stream = nil
	}
	if bw.conn != nil {
		_ = bw.conn.Close()
		bw.conn = nil
	}

	bw.failure = &PipelineError{
		PipelineIndex: pipelineIndexFromError(err),
		Seqno:         seqno,
		Err:           err,
	}
	return bw.failure
}

// Flush flushes any unwritten packets out to the datanode.
func (bw *BlockWriter) Flush() error {
	if bw.failed {
		return bw.failure
	}

	if bw.stream != nil {
		err := bw.stream.flush(true)
		if err != nil && bw.recoverOrKeepFailure(err) {
			err = bw.stream.flush(true)
		}

		if err != nil {
			return bw.fail(err)
		}
	}

	return nil
}

// Sync flushes any buffered data out to the datanode, marks it with the
// SyncBlock flag, and blocks until the entire pipeline has acknowledged it.
// This is the equivalent of hflush in the Java client: after Sync returns,
// all data written to the block so far is visible to new readers. Unlike
// Flush, it may block on the network, and can time out if a deadline is set.
func (bw *BlockWriter) Sync() error {
	if bw.failed {
		return bw.failure
	}

	if bw.stream != nil {
		err := bw.stream.sync(bw.deadline)
		if err != nil && bw.recoverOrKeepFailure(err) {
			err = bw.stream.sync(bw.deadline)
		}

		if err != nil {
			return bw.fail(err)
		}
	}

	return nil
}

// Close implements io.Closer. It flushes any unwritten packets out to the
// datanode, and sends a final packet indicating the end of the block. The
// block must still be finalized with the namenode.
func (bw *BlockWriter) Close() error {
	if bw.failed {
		return bw.failure
	}

	bw.closed = true
	if bw.conn != nil {
		defer bw.conn.Close()
	}

	if bw.stream != nil {
		// TODO: on failure, set up a recovery pipeline instead of giving up.
		err := bw.stream.finish()
		if err != nil && bw.recoverOrKeepFailure(err) {
			err = bw.stream.finish()
		}

		if err != nil {
			return bw.fail(err)
		}
	}

	return nil
}

func (bw *BlockWriter) connectNext() error {
	return bw.connectNextWith(int64(bw.Block.GetB().GetNumBytes()), bw.Offset)
}

// connectNextWith dials the head of the current pipeline and sends the write
// request. minBytesRcvd/maxBytesRcvd are the recovery bounds for the
// handshake: during recovery they delimit the data acknowledged by the old
// pipeline and the data the client may still send.
func (bw *BlockWriter) connectNextWith(minBytesRcvd, maxBytesRcvd int64) error {
	address := getDatanodeAddress(bw.pipelineNodes()[0].GetId(), bw.UseDatanodeHostname)

	if bw.DialFunc == nil {
		bw.DialFunc = (&net.Dialer{}).DialContext
	}

	conn, err := bw.DialFunc(context.Background(), "tcp", address)
	if err != nil {
		return err
	}

	// Handshake failures must not leak the socket. Ownership transfers to
	// bw.conn only once the datanode has accepted the write request.
	handshakeOK := false
	defer func() {
		if !handshakeOK {
			_ = conn.Close()
		}
	}()

	err = conn.SetDeadline(bw.deadline)
	if err != nil {
		return err
	}

	err = bw.writeBlockWriteRequest(conn, minBytesRcvd, maxBytesRcvd)
	if err != nil {
		return err
	}

	resp, err := readBlockOpResponse(conn)
	if err != nil {
		return err
	} else if resp.GetStatus() != hdfs.Status_SUCCESS {
		return fmt.Errorf("write failed: %s (%s)", resp.GetStatus().String(), resp.GetMessage())
	}

	bw.conn = conn
	bw.stream = newBlockWriteStream(conn, bw.Offset)
	handshakeOK = true
	return nil
}

func (bw *BlockWriter) pipelineNodes() []*hdfs.DatanodeInfoProto {
	if bw.pipeline == nil {
		// Copy the namenode's list: recovery removes entries in place, and
		// the LocatedBlock itself must keep all its locations.
		bw.pipeline = append([]*hdfs.DatanodeInfoProto(nil), bw.Block.GetLocs()...)
	}

	return bw.pipeline
}

func (bw *BlockWriter) currentStage() hdfs.OpWriteBlockProto_BlockConstructionStage {
	if bw.recovering {
		if bw.Append {
			return hdfs.OpWriteBlockProto_PIPELINE_SETUP_APPEND_RECOVERY
		}

		return hdfs.OpWriteBlockProto_PIPELINE_SETUP_STREAMING_RECOVERY
	}

	if bw.Append {
		return hdfs.OpWriteBlockProto_PIPELINE_SETUP_APPEND
	}

	return hdfs.OpWriteBlockProto_PIPELINE_SETUP_CREATE
}

func (bw *BlockWriter) generationTimestamp() int64 {
	if bw.Append {
		return int64(bw.Block.B.GetGenerationStamp())
	}

	return 0
}

// writeBlockWriteRequest creates an OpWriteBlock message and submits it to the
// datanode. This occurs before any writing actually occurs, and is intended
// to synchronize the client with the datanode, returning an error if the
// submitted expected state differs from the actual state on the datanode.
//
// The field "MinBytesRcvd" below is used during append operation and should be
// the block's expected size. The field "MaxBytesRcvd" is used only in the case
// of PIPELINE_SETUP_STREAMING_RECOVERY.
//
// See: https://github.com/apache/hadoop/blob/6314843881b4c67d08215e60293f8b33242b9416/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/datanode/BlockReceiver.java#L216
// And: https://github.com/apache/hadoop/blob/6314843881b4c67d08215e60293f8b33242b9416/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/datanode/fsdataset/impl/FsDatasetImpl.java#L1462
func (bw *BlockWriter) writeBlockWriteRequest(w io.Writer, minBytesRcvd, maxBytesRcvd int64) error {
	targets := bw.pipelineNodes()[1:]

	op := &hdfs.OpWriteBlockProto{
		Header: &hdfs.ClientOperationHeaderProto{
			BaseHeader: &hdfs.BaseHeaderProto{
				Block: bw.Block.GetB(),
				Token: bw.Block.GetBlockToken(),
			},
			ClientName: proto.String(bw.ClientName),
		},
		Targets:               targets,
		Stage:                 bw.currentStage().Enum(),
		PipelineSize:          proto.Uint32(uint32(len(targets))),
		MinBytesRcvd:          proto.Uint64(uint64(minBytesRcvd)),
		MaxBytesRcvd:          proto.Uint64(uint64(maxBytesRcvd)),
		LatestGenerationStamp: proto.Uint64(uint64(bw.generationTimestamp())),
		RequestedChecksum: &hdfs.ChecksumProto{
			Type:             hdfs.ChecksumTypeProto_CHECKSUM_CRC32C.Enum(),
			BytesPerChecksum: proto.Uint32(outboundChunkSize),
		},
	}

	return writeBlockOpRequest(w, writeBlockOp, op)
}
