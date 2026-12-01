package transfer

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPacketSize(t *testing.T) {
	bws := &blockWriteStream{}
	bws.buf.Write(make([]byte, outboundPacketSize*3))
	packet := bws.makePacket()

	assert.EqualValues(t, outboundPacketSize, len(packet.data))
}

func TestPacketSizeUndersize(t *testing.T) {
	bws := &blockWriteStream{}
	bws.buf.Write(make([]byte, outboundPacketSize-5))
	packet := bws.makePacket()

	assert.EqualValues(t, outboundPacketSize-5, len(packet.data))
}

func TestPacketSizeAlignment(t *testing.T) {
	bws := &blockWriteStream{}
	bws.buf.Write(make([]byte, outboundPacketSize*3))

	bws.offset = 5
	packet := bws.makePacket()

	assert.EqualValues(t, outboundChunkSize-5, len(packet.data))
}

func TestAckErrorIsVisibleBeforeAcksDone(t *testing.T) {
	bws := &blockWriteStream{}
	assert.NoError(t, bws.getAckError())

	want := errors.New("ack failed")
	bws.setAckError(want)
	assert.Equal(t, want, bws.getAckError())

	// The first failure is the useful one; later ones must not replace it.
	bws.setAckError(errors.New("second failure"))
	assert.Equal(t, want, bws.getAckError())
}

func TestWriteFailsImmediatelyOnAckError(t *testing.T) {
	bws := &blockWriteStream{}
	bws.setAckError(errors.New("ack failed"))

	n, err := bws.Write([]byte("hello"))
	assert.Equal(t, 0, n)
	assert.EqualError(t, err, "ack failed")
}
