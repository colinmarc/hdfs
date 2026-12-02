package transfer

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// This file pins down the *recovery* behavior of BlockWriter: when a datanode
// in the write pipeline fails mid-write and Recover is set, the writer must
// drop the failed node, rebuild the remaining pipeline with the
// STREAMING_RECOVERY stage, replay the packets that were never acknowledged,
// and keep the write going. With Recover unset (the default, covered by
// block_writer_failure_test.go), the same failures must still be permanent.

// readOpWriteBlockHandshake consumes the client's OpWriteBlock request on a
// mock datanode connection and replies SUCCESS, so callers can inspect the
// stage, targets and recovery parameters the client sent.
func readOpWriteBlockHandshake(conn net.Conn) (*hdfs.OpWriteBlockProto, error) {
	var opHeader [3]byte
	if _, err := io.ReadFull(conn, opHeader[:]); err != nil {
		return nil, err
	}

	op := &hdfs.OpWriteBlockProto{}
	if err := readPrefixedMessage(conn, op); err != nil {
		return nil, err
	}

	ok, err := makePrefixedMessage(&hdfs.BlockOpResponseProto{
		Status:  hdfs.Status_SUCCESS.Enum(),
		Message: proto.String("ok"),
	})
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(ok); err != nil {
		return nil, err
	}

	return op, nil
}

// enableRecovery turns on recovery for bw, with a stub for the namenode RPC
// that hands out a fresh generation stamp (FileWriter wires this to
// updateBlockForPipeline in production).
func enableRecovery(bw *BlockWriter) {
	bw.Recover = true
	bw.RecoveryStampFunc = func(b *hdfs.ExtendedBlockProto) (*hdfs.LocatedBlockProto, error) {
		newBlock := &hdfs.ExtendedBlockProto{
			PoolId:          b.PoolId,
			BlockId:         b.BlockId,
			GenerationStamp: proto.Uint64(b.GetGenerationStamp() + 1),
		}
		return &hdfs.LocatedBlockProto{
			B:          newBlock,
			BlockToken: bw.Block.GetBlockToken(),
		}, nil
	}
}

// TestInjectedRecoveryOnDownstreamAckError kills the third datanode of a
// three-node pipeline via an ack ERROR_STATUS, then checks that the writer
// rebuilds a [dn0, dn1] pipeline with the recovery stage and replays the
// unacknowledged packet.
func TestInjectedRecoveryOnDownstreamAckError(t *testing.T) {
	dns := []*injectingDatanode{
		newInjectingDatanode(t),
		newInjectingDatanode(t),
		newInjectingDatanode(t),
	}
	defer func() {
		for _, d := range dns {
			d.close()
		}
	}()

	// The surviving downstream datanode must still never be dialed directly.
	dns[1].serve(t, func(net.Conn) {})

	// First connection: ack packet 1 from all three replicas, then report an
	// ERROR from datanode 2 (index 2) for packet 2.
	dns[0].serve(t, func(conn net.Conn) {
		if err := handshakeAsDatanode(conn); err != nil {
			return
		}

		for i := 0; i < 2; i++ {
			ph, err := readTestPacket(conn)
			if err != nil {
				return
			}
			seqno := int(ph.GetSeqno())
			if seqno < 0 {
				i--
				continue
			}

			reply := allSuccess()
			if i == 1 {
				reply = []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS, hdfs.Status_ERROR}
			}
			if err := writeAck(conn, seqno, reply); err != nil {
				return
			}
		}
	})

	// Second connection (the recovery attempt): the handshake must carry the
	// recovery stage, the shrunk target list, a bumped generation stamp and
	// the recovery byte ranges. The replayed packet 2 must arrive before any
	// new data.
	var recoveredOp *hdfs.OpWriteBlockProto
	var replayedSeqnos []int64
	dns[0].serve(t, func(conn net.Conn) {
		op, err := readOpWriteBlockHandshake(conn)
		if err != nil {
			t.Errorf("recovery handshake: %v", err)
			return
		}
		recoveredOp = op

		for {
			ph, err := readTestPacket(conn)
			if err != nil {
				return
			}
			seqno := int(ph.GetSeqno())
			if seqno < 0 {
				continue
			}
			replayedSeqnos = append(replayedSeqnos, ph.GetSeqno())

			// The recovered pipeline is [dn0, dn1]: two ack replies.
			if err := writeAck(conn, seqno, []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS}); err != nil {
				return
			}
			if ph.GetLastPacketInBlock() {
				return
			}
		}
	})

	bw := newInjectedBlockWriter(t, dns)
	enableRecovery(bw)

	// Packet 1: acknowledged by all three replicas.
	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getLastAckedSeqno() == 1
	})

	// Packet 2: acked with a downstream failure. The Write itself succeeds;
	// the failure surfaces asynchronously.
	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("second Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getAckError() != nil
	})

	// Packet 3: must trigger recovery rather than a permanent failure.
	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("third Write (should recover): %v", err)
	}

	// Close must finish the recovered pipeline normally.
	if err := bw.Close(); err != nil {
		t.Fatalf("Close after recovery: %v", err)
	}

	// The recovery handshake: recovery stage, [dn1] as target, bumped
	// generation stamp, and correct recovery byte ranges.
	if recoveredOp == nil {
		t.Fatal("no recovery handshake was observed on dn0")
	}
	if got := recoveredOp.GetStage(); got != hdfs.OpWriteBlockProto_PIPELINE_SETUP_STREAMING_RECOVERY {
		t.Errorf("recovery stage = %s, want PIPELINE_SETUP_STREAMING_RECOVERY", got.String())
	}
	targets := recoveredOp.GetTargets()
	if len(targets) != 1 {
		t.Errorf("recovery targets = %d, want 1 (only dn1; dn2 removed)", len(targets))
	} else if got := targets[0].GetId().GetDatanodeUuid(); got != "dn-1" {
		t.Errorf("recovery target = %s, want dn-1", got)
	}
	if got := recoveredOp.GetHeader().GetBaseHeader().GetBlock().GetGenerationStamp(); got != 2 {
		t.Errorf("recovery generation stamp = %d, want 2", got)
	}
	if got := recoveredOp.GetMinBytesRcvd(); got != uint64(outboundPacketSize) {
		t.Errorf("MinBytesRcvd = %d, want %d (packet 1 acknowledged)", got, outboundPacketSize)
	}
	if got := recoveredOp.GetMaxBytesRcvd(); got != uint64(2*outboundPacketSize) {
		t.Errorf("MaxBytesRcvd = %d, want %d (packets 1 and 2 sent)", got, 2*outboundPacketSize)
	}

	// The replay: unacked packet 2 first, then the new packet 3, then the
	// final empty packet.
	if len(replayedSeqnos) != 3 {
		t.Fatalf("packets after recovery = %v, want seqnos [2 3 4]", replayedSeqnos)
	}
	if replayedSeqnos[0] != 2 || replayedSeqnos[1] != 3 || replayedSeqnos[2] != 4 {
		t.Errorf("packets after recovery = %v, want seqnos [2 3 4]", replayedSeqnos)
	}

	// dn1 and dn2 must never have been dialed directly by the client.
	if got := dns[1].accepted.Load(); got != 0 {
		t.Errorf("second datanode accepted %d connections, want 0", got)
	}
	if got := dns[2].accepted.Load(); got != 0 {
		t.Errorf("third datanode accepted %d connections, want 0", got)
	}
}

// TestInjectedRecoveryOnHeadDatanodeReset kills the *first* datanode with a
// TCP reset mid-write; the writer must promote dn1 to pipeline head, dial it
// directly, and replay the unacknowledged packet there.
func TestInjectedRecoveryOnHeadDatanodeReset(t *testing.T) {
	dns := []*injectingDatanode{
		newInjectingDatanode(t),
		newInjectingDatanode(t),
		newInjectingDatanode(t),
	}
	defer func() {
		for _, d := range dns {
			d.close()
		}
	}()

	// dn0: ack packet 1, then hard-reset the connection.
	dns[0].serve(t, func(conn net.Conn) {
		if err := handshakeAsDatanode(conn); err != nil {
			return
		}

		ph, err := readTestPacket(conn)
		if err != nil {
			return
		}
		if err := writeAck(conn, int(ph.GetSeqno()), allSuccess()); err != nil {
			return
		}

		time.Sleep(20 * time.Millisecond)
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	})

	// dn1 becomes the new pipeline head: recovery handshake with [dn2] as
	// target, replayed packet, then the rest of the stream.
	var recoveredOp *hdfs.OpWriteBlockProto
	dns[1].serve(t, func(conn net.Conn) {
		op, err := readOpWriteBlockHandshake(conn)
		if err != nil {
			t.Errorf("recovery handshake: %v", err)
			return
		}
		recoveredOp = op

		for {
			ph, err := readTestPacket(conn)
			if err != nil {
				return
			}
			seqno := int(ph.GetSeqno())
			if seqno < 0 {
				continue
			}
			if err := writeAck(conn, seqno, []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS}); err != nil {
				return
			}
			if ph.GetLastPacketInBlock() {
				return
			}
		}
	})

	// dn2 stays downstream and must never be dialed directly.
	dns[2].serve(t, func(net.Conn) {})

	bw := newInjectedBlockWriter(t, dns)
	enableRecovery(bw)

	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getLastAckedSeqno() == 1
	})

	// Keep writing until the reset is observed, like the non-recovering test
	// does; with Recover set, the failing Write must transparently recover.
	deadline := time.Now().Add(5 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		if _, err = bw.Write(make([]byte, outboundPacketSize)); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("Write after head failure (should recover): %v", err)
	}

	if err := bw.Close(); err != nil {
		t.Fatalf("Close after recovery: %v", err)
	}

	if recoveredOp == nil {
		t.Fatal("no recovery handshake was observed on dn1")
	}
	if got := recoveredOp.GetStage(); got != hdfs.OpWriteBlockProto_PIPELINE_SETUP_STREAMING_RECOVERY {
		t.Errorf("recovery stage = %s, want PIPELINE_SETUP_STREAMING_RECOVERY", got.String())
	}
	targets := recoveredOp.GetTargets()
	if len(targets) != 1 {
		t.Errorf("recovery targets = %d, want 1 (only dn2)", len(targets))
	} else if got := targets[0].GetId().GetDatanodeUuid(); got != "dn-2" {
		t.Errorf("recovery target = %s, want dn-2", got)
	}
	if got := recoveredOp.GetHeader().GetBaseHeader().GetBlock().GetGenerationStamp(); got != 2 {
		t.Errorf("recovery generation stamp = %d, want 2", got)
	}

	if got := dns[2].accepted.Load(); got != 0 {
		t.Errorf("third datanode accepted %d connections, want 0", got)
	}
}

// TestInjectedRecoveryExhaustionFailsPermanently checks that when every
// remaining datanode is gone (single-node pipeline fails), the writer gives up
// with the permanent error instead of retrying forever.
func TestInjectedRecoveryExhaustionFailsPermanently(t *testing.T) {
	dns := []*injectingDatanode{
		newInjectingDatanode(t),
		newInjectingDatanode(t),
	}
	defer func() {
		for _, d := range dns {
			d.close()
		}
	}()

	// dn0, first connection: ack packet 1, then fail packet 2 with an error
	// from datanode index 1 (the downstream node).
	dns[0].serve(t, func(conn net.Conn) {
		if err := handshakeAsDatanode(conn); err != nil {
			return
		}

		for i := 0; i < 2; i++ {
			ph, err := readTestPacket(conn)
			if err != nil {
				return
			}
			seqno := int(ph.GetSeqno())
			if seqno < 0 {
				i--
				continue
			}

			reply := []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS}
			if i == 1 {
				reply = []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_ERROR}
			}
			if err := writeAck(conn, seqno, reply); err != nil {
				return
			}
		}
	})

	// Recovery reconnects to dn0 alone (targets empty); this time the
	// handshake is rejected, so recovery fails and the writer must go down
	// permanently.
	dns[0].serve(t, func(conn net.Conn) {
		var opHeader [3]byte
		if _, err := io.ReadFull(conn, opHeader[:]); err != nil {
			return
		}
		if err := readPrefixedMessage(conn, &hdfs.OpWriteBlockProto{}); err != nil {
			return
		}

		ok, err := makePrefixedMessage(&hdfs.BlockOpResponseProto{
			Status:  hdfs.Status_ERROR_ACCESS_TOKEN.Enum(),
			Message: proto.String("injected handshake failure"),
		})
		if err != nil {
			return
		}
		_, _ = conn.Write(ok)
	})

	// dn1 was removed from the pipeline and must never be dialed.
	dns[1].serve(t, func(net.Conn) {})

	bw := newInjectedBlockWriter(t, dns)
	enableRecovery(bw)

	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getLastAckedSeqno() == 1
	})

	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("second Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getAckError() != nil
	})

	// This Write attempts recovery; the rejected handshake must turn into a
	// permanent pipeline failure.
	_, err := bw.Write(make([]byte, outboundPacketSize))
	if !errors.Is(err, ErrWritePipelineFailed) {
		t.Fatalf("Write after exhausted recovery = %v, want ErrWritePipelineFailed", err)
	}

	// The writer stays down.
	if _, err := bw.Write([]byte("more")); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("subsequent Write = %v, want ErrWritePipelineFailed", err)
	}
	if err := bw.Close(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Close = %v, want ErrWritePipelineFailed", err)
	}

	if got := dns[1].accepted.Load(); got != 0 {
		t.Errorf("second datanode accepted %d connections, want 0", got)
	}
}
