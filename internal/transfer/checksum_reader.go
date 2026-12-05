package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
)

// ChecksumReader provides an interface for reading the "MD5CRC32" checksums of
// individual blocks. It abstracts over reading from multiple datanodes, in
// order to be robust to failures.
type ChecksumReader struct {
	// Block is the block location provided by the namenode.
	Block *hdfs.LocatedBlockProto
	// UseDatanodeHostname specifies whether the datanodes should be connected to
	// via their hostnames (if true) or IP addresses (if false).
	UseDatanodeHostname bool
	// DialFunc is used to connect to the datanodes. If nil, then (&net.Dialer{}).DialContext is used
	DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// ReadTimeout is the maximum time to wait for the datanode response. A
	// zero value means no timeout.
	ReadTimeout time.Duration

	deadline  time.Time
	datanodes *datanodeFailover
}

// SetDeadline sets the deadline for future ReadChecksum calls. A zero value
// for t means Read will not time out.
func (cr *ChecksumReader) SetDeadline(t time.Time) error {
	cr.deadline = t
	// Return the error at connection time.
	return nil
}

// BlockChecksum is the checksum of a block along with the parameters HDFS
// uses to describe the file-wide checksum algorithm.
type BlockChecksum struct {
	// BytesPerCRC is the checksum chunk size (normally 512).
	BytesPerCRC int
	// CRCPerBlock is the number of CRCs per block, as reported by the
	// datanode. Hadoop uses 0 for the file-level MD5-of-MD5 checksum.
	CRCPerBlock int64
	// CRCType is the checksum algorithm used by the block.
	CRCType hdfs.ChecksumTypeProto
	// HasCRCType is false for older datanodes that do not report the type.
	HasCRCType bool
	// Checksum is the per-block checksum (an MD5 digest for HDFS).
	Checksum []byte
}

// ReadChecksum returns the checksum of the block.
func (cr *ChecksumReader) ReadChecksum() ([]byte, error) {
	info, err := cr.ReadChecksumInfo()
	if err != nil {
		return nil, err
	}

	return info.Checksum, nil
}

// ReadChecksumInfo returns the checksum of the block together with the
// checksum algorithm parameters reported by the datanode.
func (cr *ChecksumReader) ReadChecksumInfo() (*BlockChecksum, error) {
	if cr.datanodes == nil {
		locs := cr.Block.GetLocs()
		datanodes := make([]string, len(locs))
		for i, loc := range locs {
			dn := loc.GetId()
			datanodes[i] = getDatanodeAddress(dn, cr.UseDatanodeHostname)
		}

		cr.datanodes = newDatanodeFailover(datanodes)
	}

	if cr.datanodes.numRemaining() == 0 {
		return nil, errors.New("no datanodes available for block")
	}

	for cr.datanodes.numRemaining() > 0 {
		address := cr.datanodes.next()
		checksum, err := cr.readChecksum(address)
		if err != nil {
			cr.datanodes.recordFailure(err)
			continue
		}

		cr.datanodes.clearFailure()
		return checksum, nil
	}

	// Preserve the underlying failure so callers can tell a broken cluster
	// apart from a block that simply has no checksum response.
	if err := cr.datanodes.lastError(); err != nil {
		return nil, fmt.Errorf("no available datanodes for block: %w", err)
	}

	return nil, errors.New("no available datanodes for block")
}

func (cr *ChecksumReader) readChecksum(address string) (*BlockChecksum, error) {
	if cr.DialFunc == nil {
		cr.DialFunc = (&net.Dialer{}).DialContext
	}

	conn, err := cr.DialFunc(context.Background(), "tcp", address)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	err = conn.SetDeadline(cr.deadline)
	if err != nil {
		return nil, err
	}

	err = cr.writeBlockChecksumRequest(conn)
	if err != nil {
		return nil, err
	}

	resp, err := cr.readBlockChecksumResponse(
		newDeadlineReader(conn, cr.ReadTimeout, &cr.deadline))
	if err != nil {
		return nil, err
	}

	if resp.GetStatus() != hdfs.Status_SUCCESS {
		return nil, fmt.Errorf("checksum failed: %s (%s)", resp.GetStatus().String(), resp.GetMessage())
	} else if resp.GetChecksumResponse() == nil {
		return nil, errors.New("invalid checksum response: missing checksum response")
	}

	checksum := resp.GetChecksumResponse()
	return &BlockChecksum{
		BytesPerCRC: int(checksum.GetBytesPerCrc()),
		CRCPerBlock: int64(checksum.GetCrcPerBlock()),
		CRCType:     checksum.GetCrcType(),
		HasCRCType:  checksum.CrcType != nil,
		Checksum:    checksum.GetBlockChecksum(),
	}, nil
}

// A checksum request to a datanode:
// +-----------------------------------------------------------+
// |  Data Transfer Protocol Version, int16                    |
// +-----------------------------------------------------------+
// |  Op code, 1 byte (CHECKSUM_BLOCK = 0x55)                  |
// +-----------------------------------------------------------+
// |  varint length + OpReadBlockProto                         |
// +-----------------------------------------------------------+
func (cr *ChecksumReader) writeBlockChecksumRequest(w io.Writer) error {
	header := []byte{0x00, dataTransferVersion, checksumBlockOp}

	op := newChecksumBlockOp(cr.Block)
	opBytes, err := makePrefixedMessage(op)
	if err != nil {
		return err
	}

	req := append(header, opBytes...)
	_, err = w.Write(req)
	if err != nil {
		return err
	}

	return nil
}

// The response from the datanode:
// +-----------------------------------------------------------+
// |  varint length + BlockOpResponseProto                     |
// +-----------------------------------------------------------+
func (cr *ChecksumReader) readBlockChecksumResponse(r io.Reader) (*hdfs.BlockOpResponseProto, error) {
	resp := &hdfs.BlockOpResponseProto{}
	err := readPrefixedMessage(r, resp)
	return resp, err
}

func newChecksumBlockOp(block *hdfs.LocatedBlockProto) *hdfs.OpBlockChecksumProto {
	return &hdfs.OpBlockChecksumProto{
		Header: &hdfs.BaseHeaderProto{
			Block: block.GetB(),
			Token: block.GetBlockToken(),
		},
	}
}
