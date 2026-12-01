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

	conn     net.Conn
	deadline time.Time
	stream   *blockWriteStream
	closed   bool

	// Once a write/ack failure makes the pipeline unusable, failed is set and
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
// Unlike BlockReader, BlockWriter cannot recover a failed write pipeline. Once
// Write, Flush or Close returns an error wrapping ErrWritePipelineFailed, the
// writer is permanently unusable and must be discarded. In particular the
// caller must not ask the namenode to complete the file: the last block is
// only partially replicated, and closing it would leave a truncated file that
// looks healthy. Use FileWriter.Abandon (or remove the file) instead.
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
			return 0, bw.fail(err)
		}
	}

	n, err := bw.stream.Write(b)
	bw.Offset += int64(n)
	if err != nil {
		return n, bw.fail(err)
	}

	if blockFull {
		err = ErrEndOfBlock
	}

	return n, err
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
		if err := bw.stream.flush(true); err != nil {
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
		if err := bw.stream.sync(bw.deadline); err != nil {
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
		if err := bw.stream.finish(); err != nil {
			return bw.fail(err)
		}
	}

	return nil
}

func (bw *BlockWriter) connectNext() error {
	address := getDatanodeAddress(bw.currentPipeline()[0].GetId(), bw.UseDatanodeHostname)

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

	err = bw.writeBlockWriteRequest(conn)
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

func (bw *BlockWriter) currentPipeline() []*hdfs.DatanodeInfoProto {
	// TODO: we need to be able to reconfigure the pipeline when a node fails.
	//
	// targets := make([]*hdfs.DatanodeInfoProto, 0, len(br.pipeline))
	// for _, loc := range s.block.GetLocs() {
	// 	addr := getDatanodeAddress(loc)
	// 	for _, pipelineAddr := range br.pipeline {
	// 		if ipAddr == addr {
	// 			append(targets, loc)
	// 		}
	// 	}
	// }
	//
	// return targets

	return bw.Block.GetLocs()
}

func (bw *BlockWriter) currentStage() hdfs.OpWriteBlockProto_BlockConstructionStage {
	// TODO: this should be PIPELINE_SETUP_STREAMING_RECOVERY or
	// PIPELINE_SETUP_APPEND_RECOVERY for recovery.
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
func (bw *BlockWriter) writeBlockWriteRequest(w io.Writer) error {
	targets := bw.currentPipeline()[1:]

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
		MinBytesRcvd:          proto.Uint64(bw.Block.GetB().GetNumBytes()),
		MaxBytesRcvd:          proto.Uint64(uint64(bw.Offset)),
		LatestGenerationStamp: proto.Uint64(uint64(bw.generationTimestamp())),
		RequestedChecksum: &hdfs.ChecksumProto{
			Type:             hdfs.ChecksumTypeProto_CHECKSUM_CRC32C.Enum(),
			BytesPerChecksum: proto.Uint32(outboundChunkSize),
		},
	}

	return writeBlockOpRequest(w, writeBlockOp, op)
}
