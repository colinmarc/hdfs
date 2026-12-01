package transfer

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func checksumTestBlock(ports ...uint32) *hdfs.LocatedBlockProto {
	locs := make([]*hdfs.DatanodeInfoProto, 0, len(ports))
	for _, port := range ports {
		locs = append(locs, &hdfs.DatanodeInfoProto{
			Id: &hdfs.DatanodeIDProto{
				IpAddr:   proto.String("127.0.0.1"),
				HostName: proto.String("127.0.0.1"),
				XferPort: proto.Uint32(port),
			},
		})
	}

	return &hdfs.LocatedBlockProto{
		B: &hdfs.ExtendedBlockProto{
			PoolId:          proto.String("test-pool"),
			BlockId:         proto.Uint64(1),
			GenerationStamp: proto.Uint64(1),
		},
		Locs: locs,
	}
}

func clearTestFailures(t *testing.T, ports ...uint32) {
	t.Helper()
	t.Cleanup(func() {
		datanodeFailuresLock.Lock()
		defer datanodeFailuresLock.Unlock()
		for _, port := range ports {
			delete(datanodeFailures, net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
		}
	})
}

func TestChecksumReaderNoDatanodes(t *testing.T) {
	cr := &ChecksumReader{Block: checksumTestBlock()}

	checksum, err := cr.ReadChecksum()
	require.Error(t, err)
	assert.Nil(t, checksum)
	assert.Contains(t, err.Error(), "no datanodes available")
}

func TestChecksumReaderPreservesLastFailure(t *testing.T) {
	ports := []uint32{59101, 59102}
	clearTestFailures(t, ports...)

	cr := &ChecksumReader{
		Block: checksumTestBlock(ports...),
		DialFunc: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return nil, errors.New("dial boom")
		},
	}

	_, err := cr.ReadChecksum()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dial boom")
}

// A block checksum response with a non-SUCCESS status must be treated as a
// failure so we fail over to another replica instead of accepting a nil
// checksum as a valid result.
func TestChecksumReaderRejectsErrorStatus(t *testing.T) {
	ports := []uint32{59103, 59104}
	clearTestFailures(t, ports...)

	want := []byte{0xde, 0xad, 0xbe, 0xef}
	calls := 0

	cr := &ChecksumReader{
		Block: checksumTestBlock(ports...),
		DialFunc: func(ctx context.Context, network, addr string) (net.Conn, error) {
			calls++
			status := hdfs.Status_SUCCESS
			if calls == 1 {
				status = hdfs.Status_ERROR
			}

			client, server := net.Pipe()
			go func() {
				defer server.Close()

				buf := make([]byte, 4096)
				if _, err := server.Read(buf); err != nil {
					return
				}

				resp := &hdfs.BlockOpResponseProto{
					Status:  status.Enum(),
					Message: proto.String("fake datanode response for test"),
				}
				if status == hdfs.Status_SUCCESS {
					resp.ChecksumResponse = &hdfs.OpBlockChecksumResponseProto{
						BytesPerCrc:   proto.Uint32(512),
						CrcPerBlock:   proto.Uint64(4),
						BlockChecksum: want,
					}
				}

				b, err := makePrefixedMessage(resp)
				if err != nil {
					return
				}
				server.Write(b)
			}()

			return client, nil
		},
	}

	checksum, err := cr.ReadChecksum()
	require.NoError(t, err)
	assert.Equal(t, want, checksum)
	assert.Equal(t, 2, calls)
}
