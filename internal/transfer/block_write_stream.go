package transfer

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sync"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

const (
	outboundPacketSize = 65536
	outboundChunkSize  = 512
	maxPacketsInQueue  = 5
	heartbeatSeqno     = -1
	heartbeatInterval  = 30 * time.Second
)

// heartbeatPacket is sent every 30 seconds to keep the stream alive. It's
// always the same.
var heartbeatPacket []byte

func init() {
	b, err := proto.Marshal(&hdfs.PacketHeaderProto{
		OffsetInBlock:     proto.Int64(0),
		Seqno:             proto.Int64(heartbeatSeqno),
		LastPacketInBlock: proto.Bool(false),
		DataLen:           proto.Int32(0),
	})

	if err != nil {
		panic(err)
	}

	header := make([]byte, 6)
	binary.BigEndian.PutUint32(header, 4)
	binary.BigEndian.PutUint16(header[4:], uint16(len(b)))
	heartbeatPacket = append(header, b...)
}

// blockWriteStream writes data out to a datanode, and reads acks back.
type blockWriteStream struct {
	block *hdfs.LocatedBlockProto

	conn   io.ReadWriter
	buf    bytes.Buffer
	offset int64
	closed bool

	// lastSyncedOffset is the offset up to which data has been sent with the
	// SyncBlock flag set, so the datanodes have made it visible to readers.
	lastSyncedOffset int64

	packets chan int
	seqno   int

	ackMu          sync.Mutex
	ackError       error
	acksDone       chan struct{}
	lastAckedSeqno int

	// unacked holds packets that have been written but not yet acknowledged
	// by the whole pipeline, in seqno order. ackedOffset is the block offset
	// up to which data has been acknowledged. Both are guarded by ackMu, and
	// are what a successor stream needs in order to replay them after a
	// pipeline recovery.
	unacked     []outboundPacket
	ackedOffset int64

	heartbeats chan struct{}
	writeLock  sync.Mutex

	// stopped is guarded by writeLock. It makes the shutdown path idempotent so
	// finish() and abort() can never close the same channel twice.
	stopped bool
}

type outboundPacket struct {
	seqno     int
	offset    int64
	last      bool
	sync      bool
	checksums []byte
	data      []byte
}

type ackError struct {
	pipelineIndex int
	seqno         int
	status        hdfs.Status
}

func (ae ackError) Error() string {
	return fmt.Sprintf("Ack error from datanode %d (seqno %d): %s",
		ae.pipelineIndex, ae.seqno, ae.status.String())
}

var ErrInvalidSeqno = errors.New("invalid ack sequence number")

func newBlockWriteStream(conn io.ReadWriter, offset int64) *blockWriteStream {
	s := &blockWriteStream{
		conn:       conn,
		offset:     offset,
		seqno:      1,
		packets:    make(chan int, maxPacketsInQueue),
		acksDone:   make(chan struct{}),
		heartbeats: make(chan struct{}),
	}

	// Send idle heartbeats every 30 seconds.
	go s.writeHeartbeats()

	// Ack packets in the background.
	go func() {
		s.ackPackets()
		close(s.acksDone)
	}()

	return s
}

func (s *blockWriteStream) Write(b []byte) (int, error) {
	if s.closed {
		return 0, io.ErrClosedPipe
	}

	if err := s.getAckError(); err != nil {
		return 0, err
	}

	n, _ := s.buf.Write(b)
	err := s.flush(false)
	return n, err
}

// replay seeds the stream with state carried over from a failed predecessor:
// the packets that were written but never acknowledged (which are sent again,
// preserving their seqnos and sync flags), and the bytes that never made it
// into a packet at all. ackedOffset is the offset acknowledged by the old
// pipeline; it becomes the new stream's baseline for both the offset and the
// sync bookkeeping.
func (s *blockWriteStream) replay(unacked []outboundPacket, buf []byte, ackedOffset int64) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	s.offset = ackedOffset
	s.lastSyncedOffset = ackedOffset

	// Queue every replayed packet up front, before sending any of them: if a
	// send fails midway, the packets that were never written stay in the
	// unacked queue for a later recovery attempt.
	s.ackMu.Lock()
	s.unacked = append(s.unacked, unacked...)
	s.ackMu.Unlock()

	for _, p := range unacked {
		s.packets <- p.seqno
		s.seqno = p.seqno + 1
		s.offset = p.offset + int64(len(p.data))
		if err := s.writePacket(p); err != nil {
			return err
		}
	}

	if len(buf) > 0 {
		s.buf.Write(buf)
	}

	return nil
}

// recoverySnapshot tears the stream down and returns everything a successor
// stream must re-send after a pipeline failure: the buffered-but-unpacketized
// bytes, the packets that were written but never acknowledged, and the block
// offset acknowledged so far (which becomes MinBytesRcvd in the recovery
// handshake).
func (s *blockWriteStream) recoverySnapshot() (buf []byte, unacked []outboundPacket, ackedOffset int64) {
	_ = s.shutdown(true)

	s.ackMu.Lock()
	unacked = s.unacked
	ackedOffset = s.ackedOffset
	s.ackMu.Unlock()

	// The stream is dead at this point, so the buffer is no longer being
	// written to concurrently; copy it out to detach from its storage.
	buf = append([]byte(nil), s.buf.Bytes()...)
	s.buf.Reset()

	return buf, unacked, ackedOffset
}

// finish flushes the rest of the buffered bytes, and then sends a final empty
// packet signifying the end of the block.
func (s *blockWriteStream) finish() error {
	if s.closed {
		// abort() (or a previous finish) already tore the stream down.
		return s.getAckError()
	}

	var writeErr error
	if s.getAckError() == nil {
		if err := s.flush(true); err != nil {
			writeErr = err
		} else {
			// The last packet has no data; it's just a marker that the block is
			// finished.
			lastPacket := outboundPacket{
				seqno:     s.seqno,
				offset:    s.offset,
				last:      true,
				checksums: []byte{},
				data:      []byte{},
			}

			// Guard the send against a concurrent abort so we never write to a
			// closed packets channel.
			s.writeLock.Lock()
			if !s.stopped {
				s.packets <- lastPacket.seqno
				if err := s.writePacket(lastPacket); err != nil {
					writeErr = err
				}
			}
			s.writeLock.Unlock()
		}
	}

	if err := s.shutdown(false); err != nil {
		return err
	}

	return writeErr
}

// abort gives up on the stream immediately. Unlike finish(), it closes the
// underlying connection first so the ack goroutine cannot stay blocked in a
// socket read forever (the datanode may have died without sending an ack).
func (s *blockWriteStream) abort(err error) error {
	if err == nil {
		err = io.ErrClosedPipe
	}
	s.setAckError(err)
	return s.shutdown(true)
}

// shutdown stops the heartbeat goroutine, optionally closes the connection,
// closes the packets channel and waits for the ack goroutine to exit. It is
// idempotent and is the single place where those channels are closed.
func (s *blockWriteStream) shutdown(closeConn bool) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	if s.stopped {
		return s.getAckError()
	}
	s.stopped = true
	s.closed = true

	close(s.heartbeats)

	if closeConn {
		if c, ok := s.conn.(io.Closer); ok {
			_ = c.Close()
		}
	}

	close(s.packets)
	<-s.acksDone

	return s.getAckError()
}

// flush parcels out the buffered bytes into packets, which it then flushes to
// the datanode. We keep around a reference to the packet, in case the ack
// fails, and we need to send it again later.
func (s *blockWriteStream) flush(force bool) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	for s.buf.Len() > 0 && (force || s.buf.Len() >= outboundPacketSize) {
		packet := s.makePacket()

		// Queue the packet for the ack reader before sending it: if the send
		// fails, it stays in the queue (nothing was acknowledged), so a later
		// recovery attempt replays it.
		s.ackMu.Lock()
		s.unacked = append(s.unacked, packet)
		s.ackMu.Unlock()

		s.packets <- packet.seqno
		s.offset += int64(len(packet.data))
		s.seqno++

		err := s.writePacket(packet)
		if err != nil {
			return err
		}
	}

	return nil
}

// sync flushes any buffered bytes out to the datanode as packets with the
// SyncBlock flag set, which forces the datanodes to persist the data, make it
// visible to readers, and report the new block length to the namenode. This
// matches the behavior of hflush in the Java client, including the case where
// the buffer is empty but data has been sent since the last sync (an empty
// packet is sent to carry the flag, just like flushOrSync does).
//
// It then blocks until the entire pipeline has acknowledged, so that all data
// written so far is guaranteed visible (and durable) when it returns.
func (s *blockWriteStream) sync(deadline time.Time) error {
	if s.closed {
		// abort() or finish() already tore the stream down.
		if err := s.getAckError(); err != nil {
			return err
		}

		return io.ErrClosedPipe
	}

	s.writeLock.Lock()

	var writeErr error
	syncSeqno := 0

	for s.buf.Len() > 0 {
		packet := s.makePacket()
		if s.buf.Len() == 0 {
			// The last packet of this flush carries the sync flag.
			packet.sync = true
		}

		s.ackMu.Lock()
		s.unacked = append(s.unacked, packet)
		s.ackMu.Unlock()

		s.packets <- packet.seqno
		s.offset += int64(len(packet.data))
		syncSeqno = packet.seqno
		s.seqno++

		if err := s.writePacket(packet); err != nil {
			writeErr = err
			break
		}
	}

	// Nothing was buffered, but data has been written (and packetized) since
	// the last sync, so those packets went out without the sync flag. Send an
	// empty packet to carry the flag, like the Java client does.
	if writeErr == nil && syncSeqno == 0 && s.offset > s.lastSyncedOffset {
		packet := outboundPacket{
			seqno:     s.seqno,
			offset:    s.offset,
			checksums: []byte{},
			data:      []byte{},
			sync:      true,
		}

		s.ackMu.Lock()
		s.unacked = append(s.unacked, packet)
		s.ackMu.Unlock()

		s.packets <- packet.seqno
		syncSeqno = packet.seqno
		s.seqno++

		writeErr = s.writePacket(packet)
	}

	s.lastSyncedOffset = s.offset
	s.writeLock.Unlock()

	if writeErr != nil {
		return writeErr
	}

	// Nothing new to sync; outstanding acks (if any) were already waited for
	// by a previous sync.
	if syncSeqno == 0 {
		return nil
	}

	return s.waitAcked(syncSeqno, deadline)
}

// waitAcked blocks until the pipeline has acknowledged the given packet
// seqno, the deadline passes, or an ack error occurs.
func (s *blockWriteStream) waitAcked(seqno int, deadline time.Time) error {
	for {
		if err := s.getAckError(); err != nil {
			return err
		}

		s.ackMu.Lock()
		acked := s.lastAckedSeqno
		s.ackMu.Unlock()

		if acked >= seqno {
			return nil
		}

		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return fmt.Errorf("timed out waiting for ack of packet %d (last acked: %d)", seqno, acked)
		}

		time.Sleep(2 * time.Millisecond)
	}
}

func (s *blockWriteStream) makePacket() outboundPacket {
	packetLength := outboundPacketSize
	if s.buf.Len() < outboundPacketSize {
		packetLength = s.buf.Len()
	}

	// If we're starting from a weird offset (usually because of an Append), HDFS
	// gets unhappy unless we first align to a chunk boundary with a small packet.
	// Otherwise it yells at us with "a partial chunk must be sent in an
	// individual packet" or just complains about a corrupted block.
	alignment := int(s.offset) % outboundChunkSize
	if alignment > 0 && packetLength > (outboundChunkSize-alignment) {
		packetLength = outboundChunkSize - alignment
	}

	numChunks := int(math.Ceil(float64(packetLength) / float64(outboundChunkSize)))
	packet := outboundPacket{
		seqno:     s.seqno,
		offset:    s.offset,
		last:      false,
		checksums: make([]byte, numChunks*4),
		data:      s.buf.Next(packetLength),
	}

	// Fill in the checksum for each chunk of data.
	tab := crc32.MakeTable(crc32.Castagnoli)
	for i := 0; i < numChunks; i++ {
		chunkOff := i * outboundChunkSize
		chunkEnd := chunkOff + outboundChunkSize
		if chunkEnd >= len(packet.data) {
			chunkEnd = len(packet.data)
		}

		checksum := crc32.Checksum(packet.data[chunkOff:chunkEnd], tab)
		binary.BigEndian.PutUint32(packet.checksums[i*4:], checksum)
	}

	return packet
}

// ackPackets is meant to run in the background, reading acks and setting
// ackError if one fails.
func (s *blockWriteStream) ackPackets() {
	reader := bufio.NewReader(s.conn)

Acks:
	for {
		p, ok := <-s.packets
		if !ok {
			// All packets all acked.
			return
		}

		var seqno int
		for {
			// If we fail to read the ack at all, that counts as a failure from the
			// first datanode (the one we're connected to).
			ack := &hdfs.PipelineAckProto{}
			err := readPrefixedMessage(reader, ack)
			if err != nil {
				s.setAckError(err)
				break Acks
			}

			seqno = int(ack.GetSeqno())

			for i, status := range ack.GetReply() {
				if status != hdfs.Status_SUCCESS {
					s.setAckError(ackError{status: status, seqno: seqno, pipelineIndex: i})
					break Acks
				}
			}

			if seqno != heartbeatSeqno {
				break
			}
		}

		if seqno != p {
			s.setAckError(ErrInvalidSeqno)
			break Acks
		}

		// Record the highest seqno acknowledged by the entire pipeline, and
		// retire the packet from the unacked queue so a recovery attempt
		// doesn't replay it. ackedOffset tells the recovery handshake what
		// data is durable (MinBytesRcvd).
		s.ackMu.Lock()
		s.lastAckedSeqno = p
		if len(s.unacked) > 0 && s.unacked[0].seqno == p {
			acked := s.unacked[0]
			s.unacked = s.unacked[1:]
			s.ackedOffset = acked.offset + int64(len(acked.data))
		}
		s.ackMu.Unlock()
	}

	// Once we've seen an error, just keep reading packets off the channel (but
	// not off the socket) until the writing thread figures it out. If we don't,
	// the upstream thread could deadlock waiting for the channel to have space.
	for range s.packets {
	}
}

// setAckError records the first ack failure. It is called from the ack
// goroutine, so the error must be visible to writers before that goroutine
// exits; waiting for acksDone would delay the failure until finish().
func (s *blockWriteStream) setAckError(err error) {
	s.ackMu.Lock()
	defer s.ackMu.Unlock()

	if s.ackError == nil {
		s.ackError = err
	}
}

func (s *blockWriteStream) getAckError() error {
	s.ackMu.Lock()
	defer s.ackMu.Unlock()

	return s.ackError
}

// getLastAckedSeqno returns the highest packet seqno acknowledged by the whole
// pipeline so far, or 0 if none has been acked. It is safe to call while the
// ack goroutine is running.
func (s *blockWriteStream) getLastAckedSeqno() int {
	s.ackMu.Lock()
	defer s.ackMu.Unlock()

	return s.lastAckedSeqno
}

// A packet for the datanode:
// +-----------------------------------------------------------+
// |  uint32 length of the packet                              |
// +-----------------------------------------------------------+
// |  size of the PacketHeaderProto, uint16                    |
// +-----------------------------------------------------------+
// |  PacketHeaderProto                                        |
// +-----------------------------------------------------------+
// |  N checksums, 4 bytes each                                |
// +-----------------------------------------------------------+
// |  N chunks of payload data                                 |
// +-----------------------------------------------------------+
func (s *blockWriteStream) writePacket(p outboundPacket) error {
	headerInfo := &hdfs.PacketHeaderProto{
		OffsetInBlock:     proto.Int64(p.offset),
		Seqno:             proto.Int64(int64(p.seqno)),
		LastPacketInBlock: proto.Bool(p.last),
		SyncBlock:         proto.Bool(p.sync),
		DataLen:           proto.Int32(int32(len(p.data))),
	}

	// Don't ask me why this doesn't include the header proto...
	totalLength := len(p.data) + len(p.checksums) + 4

	header := make([]byte, 6, 6+totalLength)
	infoBytes, err := proto.Marshal(headerInfo)
	if err != nil {
		return err
	}

	binary.BigEndian.PutUint32(header, uint32(totalLength))
	binary.BigEndian.PutUint16(header[4:], uint16(len(infoBytes)))
	header = append(header, infoBytes...)
	header = append(header, p.checksums...)
	header = append(header, p.data...)

	_, err = s.conn.Write(header)
	if err != nil {
		return err
	}

	return nil
}

func (s *blockWriteStream) writeHeartbeats() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.writeLock.Lock()
			s.conn.Write(heartbeatPacket)
			s.writeLock.Unlock()
		case <-s.heartbeats:
			return
		}
	}
}
