package transfer

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// This file is a protocol-level fault injection harness. It starts real TCP
// listeners that speak the DataTransferProtocol handshake and packet/ack
// exchange, then injects a pipeline failure mid-write. It is the closest we can
// get to "kill a datanode" without touching a real (production) cluster.

type injectingDatanode struct {
	listener net.Listener
	accepted atomic.Int32

	// Handlers are dispatched to connections in FIFO order: the first
	// accepted connection runs the first handler passed to serve, and so on.
	// A single pump goroutine keeps this ordering deterministic; spawning one
	// goroutine per serve call would let two parked Accepts race over which
	// handler handles the next connection.
	mu       sync.Mutex
	handlers []func(net.Conn)
	pumping  bool
}

func newInjectingDatanode(t *testing.T) *injectingDatanode {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	return &injectingDatanode{listener: ln}
}

func (d *injectingDatanode) addr() (string, uint32) {
	tcp := d.listener.Addr().(*net.TCPAddr)
	return tcp.IP.String(), uint32(tcp.Port)
}

func (d *injectingDatanode) close() { _ = d.listener.Close() }

// serve queues handle for the next accepted connection, in order of the serve
// calls. Connections beyond the queued handlers are counted and closed.
func (d *injectingDatanode) serve(t *testing.T, handle func(net.Conn)) {
	t.Helper()

	d.mu.Lock()
	d.handlers = append(d.handlers, handle)
	start := !d.pumping
	d.pumping = true
	d.mu.Unlock()

	if !start {
		return
	}

	go func() {
		for {
			conn, err := d.listener.Accept()
			if err != nil {
				return
			}

			d.accepted.Add(1)

			d.mu.Lock()
			empty := len(d.handlers) == 0
			var handle func(net.Conn)
			if !empty {
				handle = d.handlers[0]
				d.handlers = d.handlers[1:]
			}
			d.mu.Unlock()

			if empty {
				// No handler expected this connection; just drop it.
				_ = conn.Close()
				continue
			}

			func() {
				defer conn.Close()
				handle(conn)
			}()
		}
	}()
}

func handshakeAsDatanode(conn net.Conn) error {
	var opHeader [3]byte
	if _, err := io.ReadFull(conn, opHeader[:]); err != nil {
		return err
	}

	var op hdfs.OpWriteBlockProto
	if err := readPrefixedMessage(conn, &op); err != nil {
		return err
	}

	ok, err := makePrefixedMessage(&hdfs.BlockOpResponseProto{
		Status:  hdfs.Status_SUCCESS.Enum(),
		Message: proto.String("ok"),
	})
	if err != nil {
		return err
	}

	_, err = conn.Write(ok)
	return err
}

func writeAck(conn net.Conn, seqno int, reply []hdfs.Status) error {
	ack, err := makePrefixedMessage(&hdfs.PipelineAckProto{
		Seqno: proto.Int64(int64(seqno)),
		Reply: reply,
	})
	if err != nil {
		return err
	}

	_, err = conn.Write(ack)
	return err
}

func allSuccess() []hdfs.Status {
	return []hdfs.Status{hdfs.Status_SUCCESS, hdfs.Status_SUCCESS, hdfs.Status_SUCCESS}
}

// newInjectedBlockWriter builds a BlockWriter whose pipeline is the three
// given datanodes, in order, and dials them over real TCP.
func newInjectedBlockWriter(t *testing.T, dns []*injectingDatanode) *BlockWriter {
	t.Helper()

	locs := make([]*hdfs.DatanodeInfoProto, 0, len(dns))
	for i, d := range dns {
		ip, port := d.addr()
		locs = append(locs, &hdfs.DatanodeInfoProto{
			Id: &hdfs.DatanodeIDProto{
				IpAddr:       proto.String(ip),
				HostName:     proto.String("localhost"),
				DatanodeUuid: proto.String("dn-" + string(rune('0'+i))),
				XferPort:     proto.Uint32(port),
				InfoPort:     proto.Uint32(port + 1),
				IpcPort:      proto.Uint32(port + 2),
			},
		})
	}

	return &BlockWriter{
		ClientName: "go-hdfs-inject",
		Block: &hdfs.LocatedBlockProto{
			B: &hdfs.ExtendedBlockProto{
				PoolId:          proto.String("BP-inject"),
				BlockId:         proto.Uint64(42),
				GenerationStamp: proto.Uint64(1),
			},
			Locs: locs,
		},
		BlockSize: 128 * 1024 * 1024,
		DialFunc:  (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
	}
}

func TestInjectedPipelineFailureOnDownstreamAck(t *testing.T) {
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

	// The downstream datanodes must never be dialed directly. Accept (and
	// count) any connection so an accidental direct dial becomes visible.
	dns[1].serve(t, func(net.Conn) {})
	dns[2].serve(t, func(net.Conn) {})

	// Only the first datanode is dialed by the client; it would forward to the
	// rest of the pipeline. The second ack reports a failure from the third
	// datanode (index 2), which is exactly what HDFS puts in PipelineAckProto.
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

		// Stop acking; the client must surface the failure from the ack error
		// rather than blocking forever.
	})

	bw := newInjectedBlockWriter(t, dns)

	// Packet 1: acknowledged by all three replicas.
	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getLastAckedSeqno() == 1
	})

	// Packet 2: acked with a downstream failure.
	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("second Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getAckError() != nil
	})

	// Packet 3: must fail locally before touching the network.
	_, err := bw.Write(make([]byte, outboundPacketSize))
	if !errors.Is(err, ErrWritePipelineFailed) {
		t.Fatalf("third Write error = %v, want ErrWritePipelineFailed", err)
	}

	var pe *PipelineError
	if !errors.As(err, &pe) {
		t.Fatalf("error is %T, want *PipelineError", err)
	}
	if pe.PipelineIndex != 2 {
		t.Errorf("PipelineIndex = %d, want 2 (third datanode)", pe.PipelineIndex)
	}
	if pe.Seqno != 1 {
		t.Errorf("Seqno = %d, want 1", pe.Seqno)
	}

	if err := bw.Close(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Close error = %v, want ErrWritePipelineFailed", err)
	}

	// The client must never dial the downstream datanodes directly: HDFS write
	// pipelines are built hop by hop by the first datanode.
	if got := dns[1].accepted.Load(); got != 0 {
		t.Errorf("second datanode accepted %d connections, want 0", got)
	}
	if got := dns[2].accepted.Load(); got != 0 {
		t.Errorf("third datanode accepted %d connections, want 0", got)
	}
}

func TestInjectedDatanodeResetMidWrite(t *testing.T) {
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

	// Ack the first packet, then hard-reset the connection (RST) while the
	// client is still writing: this is the closest local analogue of killing a
	// datanode process.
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

		// Give the ack a moment to be consumed, then reset.
		time.Sleep(20 * time.Millisecond)
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	})

	bw := newInjectedBlockWriter(t, dns)

	if _, err := bw.Write(make([]byte, outboundPacketSize)); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	waitFor(t, func() bool {
		return bw.stream != nil && bw.stream.getLastAckedSeqno() == 1
	})

	// Keep writing until the reset is observed. The failure may show up as a
	// write error or as an ack read error; both must become a PipelineError.
	var lastErr error
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, lastErr = bw.Write(make([]byte, outboundPacketSize)); lastErr != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if !errors.Is(lastErr, ErrWritePipelineFailed) {
		t.Fatalf("Write error = %v, want ErrWritePipelineFailed", lastErr)
	}

	if err := bw.Close(); !errors.Is(err, ErrWritePipelineFailed) {
		t.Errorf("Close error = %v, want ErrWritePipelineFailed", err)
	}
}
