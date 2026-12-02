package transfer

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// fakeDatanode speaks just enough of the data transfer protocol to accept an
// OpWriteBlock handshake and acknowledge packets. ackFn is the fault injection
// point: it returns the per-datanode statuses for a given packet seqno.
type fakeDatanode struct {
	conn      net.Conn
	closeOnce sync.Once
}

func startFakeDatanode(t *testing.T, conn net.Conn, ackFn func(seqno int) []hdfs.Status) *fakeDatanode {
	t.Helper()

	fd := &fakeDatanode{conn: conn}
	go func() {
		defer fd.Close()

		var opHeader [3]byte
		if _, err := io.ReadFull(conn, opHeader[:]); err != nil {
			return
		}

		var op hdfs.OpWriteBlockProto
		if err := readPrefixedMessage(conn, &op); err != nil {
			return
		}

		ok, err := makePrefixedMessage(&hdfs.BlockOpResponseProto{
			Status: hdfs.Status_SUCCESS.Enum(),
		})
		if err != nil {
			return
		}
		if _, err := conn.Write(ok); err != nil {
			return
		}

		for {
			ph, err := readTestPacket(conn)
			if err != nil {
				return
			}

			seqno := int(ph.GetSeqno())
			if seqno < 0 {
				continue // heartbeat
			}

			ack, err := makePrefixedMessage(&hdfs.PipelineAckProto{
				Seqno: proto.Int64(int64(seqno)),
				Reply: ackFn(seqno),
			})
			if err != nil {
				return
			}
			if _, err := conn.Write(ack); err != nil {
				return
			}
		}
	}()

	return fd
}

func (fd *fakeDatanode) Close() {
	fd.closeOnce.Do(func() { _ = fd.conn.Close() })
}

// readTestPacket consumes one packet written by blockWriteStream.writePacket.
// The 4-byte length prefix is unreliable (it excludes the header proto), so the
// payload size is taken from the PacketHeaderProto instead.
func readTestPacket(r io.Reader) (*hdfs.PacketHeaderProto, error) {
	var prefix [6]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}

	headerLen := int(binary.BigEndian.Uint16(prefix[4:6]))
	headerBytes := make([]byte, headerLen)
	if _, err := io.ReadFull(r, headerBytes); err != nil {
		return nil, err
	}

	ph := &hdfs.PacketHeaderProto{}
	if err := proto.Unmarshal(headerBytes, ph); err != nil {
		return nil, err
	}

	dataLen := int(ph.GetDataLen())
	numChunks := (dataLen + outboundChunkSize - 1) / outboundChunkSize
	if _, err := io.CopyN(io.Discard, r, int64(numChunks*4+dataLen)); err != nil {
		return nil, err
	}

	return ph, nil
}

func testLocatedBlock(numLocs int) *hdfs.LocatedBlockProto {
	locs := make([]*hdfs.DatanodeInfoProto, 0, numLocs)
	for i := 0; i < numLocs; i++ {
		locs = append(locs, &hdfs.DatanodeInfoProto{
			Id: &hdfs.DatanodeIDProto{
				IpAddr:       proto.String("127.0.0.1"),
				HostName:     proto.String("localhost"),
				DatanodeUuid: proto.String(fmt.Sprintf("dn-%d", i)),
				XferPort:     proto.Uint32(uint32(50010 + i)),
				InfoPort:     proto.Uint32(uint32(50075 + i)),
				IpcPort:      proto.Uint32(uint32(50020 + i)),
			},
		})
	}

	return &hdfs.LocatedBlockProto{
		B: &hdfs.ExtendedBlockProto{
			PoolId:          proto.String("BP-test"),
			BlockId:         proto.Uint64(1234),
			GenerationStamp: proto.Uint64(1),
		},
		Locs: locs,
	}
}

func newTestBlockWriter(client net.Conn) *BlockWriter {
	return &BlockWriter{
		ClientName: "go-hdfs-test",
		Block:      testLocatedBlock(3),
		BlockSize:  128 * 1024 * 1024,
		DialFunc: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return client, nil
		},
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	t.Fatal("condition not met within timeout")
}

func TestBlockWriterFailsOnPipelineAckError(t *testing.T) {
	client, server := net.Pipe()
	dn := startFakeDatanode(t, server, func(seqno int) []hdfs.Status {
		return []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS, hdfs.Status_ERROR}
	})
	defer dn.Close()

	bw := newTestBlockWriter(client)

	n, err := bw.Write(make([]byte, outboundPacketSize))
	if err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}
	if n != outboundPacketSize {
		t.Fatalf("Write n = %d, want %d", n, outboundPacketSize)
	}

	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getAckError() != nil
	})

	_, err = bw.Write([]byte("x"))
	if !errors.Is(err, ErrWritePipelineFailed) {
		t.Fatalf("Write error = %v, want ErrWritePipelineFailed", err)
	}

	var pe *PipelineError
	if !errors.As(err, &pe) {
		t.Fatalf("error is %T, want *PipelineError", err)
	}
	if pe.PipelineIndex != 2 {
		t.Errorf("PipelineIndex = %d, want 2", pe.PipelineIndex)
	}
	if pe.Seqno != 0 {
		t.Errorf("Seqno = %d, want 0 (no packet was acked)", pe.Seqno)
	}

	// Once failed, every entry point must keep returning the same error and
	// Close must not try to send the final packet.
	if _, err := bw.Write([]byte("more")); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("second Write error = %v, want ErrWritePipelineFailed", err)
	}
	if err := bw.Flush(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Flush error = %v, want ErrWritePipelineFailed", err)
	}
	if err := bw.Close(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Close error = %v, want ErrWritePipelineFailed", err)
	}

	// Abort must be idempotent.
	bw.Abort()
}

func TestBlockWriterFailsWhenDatanodeDisconnects(t *testing.T) {
	client, server := net.Pipe()

	go func() {
		var opHeader [3]byte
		if _, err := io.ReadFull(server, opHeader[:]); err != nil {
			_ = server.Close()
			return
		}
		var op hdfs.OpWriteBlockProto
		if err := readPrefixedMessage(server, &op); err != nil {
			_ = server.Close()
			return
		}
		ok, err := makePrefixedMessage(&hdfs.BlockOpResponseProto{
			Status: hdfs.Status_SUCCESS.Enum(),
		})
		if err != nil {
			_ = server.Close()
			return
		}
		if _, err := server.Write(ok); err != nil {
			_ = server.Close()
			return
		}

		// Accept one packet, then vanish without acking it.
		if _, err := readTestPacket(server); err != nil {
			_ = server.Close()
			return
		}
		_ = server.Close()
	}()

	bw := newTestBlockWriter(client)

	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}

	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getAckError() != nil
	})

	if err := bw.Close(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Close error = %v, want ErrWritePipelineFailed", err)
	}

	if _, err := bw.Write([]byte("x")); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Write after failure = %v, want ErrWritePipelineFailed", err)
	}
}

func TestBlockWriterRecordsLastAckedSeqno(t *testing.T) {
	client, server := net.Pipe()
	dn := startFakeDatanode(t, server, func(seqno int) []hdfs.Status {
		if seqno <= 2 {
			return []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS, hdfs.Status_SUCCESS}
		}
		return []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS, hdfs.Status_ERROR}
	})
	defer dn.Close()

	bw := newTestBlockWriter(client)

	// Three full packets: seqno 1 and 2 ack cleanly, seqno 3 fails downstream.
	if _, err := bw.Write(make([]byte, 3*outboundPacketSize)); err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}

	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getAckError() != nil
	})

	_, err := bw.Write([]byte("x"))
	if !errors.Is(err, ErrWritePipelineFailed) {
		t.Fatalf("Write error = %v, want ErrWritePipelineFailed", err)
	}

	var pe *PipelineError
	if !errors.As(err, &pe) {
		t.Fatalf("error is %T, want *PipelineError", err)
	}
	if pe.Seqno != 2 {
		t.Errorf("Seqno = %d, want 2 (last successfully acked packet)", pe.Seqno)
	}
	if pe.PipelineIndex != 2 {
		t.Errorf("PipelineIndex = %d, want 2", pe.PipelineIndex)
	}
}

func TestBlockWriterAbortDoesNotBlock(t *testing.T) {
	client, server := net.Pipe()
	dn := startFakeDatanode(t, server, func(seqno int) []hdfs.Status {
		return []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS, hdfs.Status_SUCCESS}
	})
	defer dn.Close()

	bw := newTestBlockWriter(client)

	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("unexpected write error: %v", err)
	}

	done := make(chan struct{})
	go func() {
		bw.Abort()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Abort blocked waiting for background goroutines")
	}

	if _, err := bw.Write([]byte("x")); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Write after Abort = %v, want ErrWritePipelineFailed", err)
	}
	if err := bw.Close(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Close after Abort = %v, want ErrWritePipelineFailed", err)
	}
}
