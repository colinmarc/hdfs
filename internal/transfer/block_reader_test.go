package transfer

import (
	"bytes"
	"encoding/binary"
	"testing"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// makeReadBlockStream builds a blockReadStream that serves a single packet
// containing data, with checksums disabled.
func makeReadBlockStream(data []byte) *blockReadStream {
	header := &hdfs.PacketHeaderProto{
		OffsetInBlock:     proto.Int64(0),
		Seqno:             proto.Int64(0),
		DataLen:           proto.Int32(int32(len(data))),
		LastPacketInBlock: proto.Bool(true),
	}

	headerBytes, _ := proto.Marshal(header)

	var buf bytes.Buffer
	// The reader ignores the first four bytes; the last two are the header
	// length.
	binary.Write(&buf, binary.BigEndian, uint32(len(headerBytes)+len(data)))
	binary.Write(&buf, binary.BigEndian, uint16(len(headerBytes)))
	buf.Write(headerBytes)
	buf.Write(data)

	return newBlockReadStream(&buf, 8, nil, 0)
}

func TestBlockReaderSkipUpdatesOffset(t *testing.T) {
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}

	br := &BlockReader{
		Block: &hdfs.LocatedBlockProto{
			B: &hdfs.ExtendedBlockProto{NumBytes: proto.Uint64(uint64(len(data)))},
		},
		datanodes: newDatanodeFailover(nil),
		stream:    makeReadBlockStream(data),
	}

	require.NoError(t, br.Skip(10))
	assert.EqualValues(t, 10, br.Offset, "Skip must advance the reader offset")

	buf := make([]byte, 4)
	n, err := br.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, data[10:14], buf[:n])
}
