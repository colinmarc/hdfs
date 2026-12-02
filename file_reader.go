package hdfs

import (
	"crypto/cipher"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/colinmarc/hdfs/v2/internal/rpc"
	"github.com/colinmarc/hdfs/v2/internal/transfer"
	"google.golang.org/protobuf/proto"
)

// A FileReader represents an existing file or directory in HDFS. It implements
// io.Reader, io.ReaderAt, io.Seeker, and io.Closer, and can only be used for
// reads. For writes, see FileWriter and Client.Create.
type FileReader struct {
	client *Client
	name   string
	info   os.FileInfo

	blocks      []*hdfs.LocatedBlockProto
	blockReader *transfer.BlockReader
	deadline    time.Time
	offset      int64

	// underConstruction is set if the file is still being written by
	// another client (or this one, before Close).
	underConstruction bool
	// ucLength is the visible length of the file while under construction:
	// the sum of all complete blocks plus the visible length of the last
	// block, as reported by the datanode. The namenode only knows the
	// length of the last block once it is finalized (via Close) or fsynced
	// (hsync), so this is what makes hflushed data readable.
	ucLength int64

	readdirLast string

	closed bool

	// encryption
	enc *transparentEncryptionInfo
}

// A transparentEncryptionInfo is a key and iv to encrypt or decrypt file data
type transparentEncryptionInfo struct {
	key    []byte
	iv     []byte
	cipher cipher.Block
	stream cipher.Stream
}

// Open returns an FileReader which can be used for reading.
func (c *Client) Open(name string) (*FileReader, error) {
	info, err := c.getFileInfo(name)
	if err != nil {
		return nil, &os.PathError{"open", name, interpretException(err)}
	}

	status, ok := info.Sys().(*FileStatus)
	if !ok {
		return nil, &os.PathError{"open", name, errors.New("internal error: fail to access file status")}
	}

	var enc *transparentEncryptionInfo
	if status.FileEncryptionInfo != nil {
		enc, err = c.kmsGetKey(status.FileEncryptionInfo)
		if err != nil {
			return nil, &os.PathError{"open", name, err}
		}
	}

	return &FileReader{
		client: c,
		name:   name,
		info:   info,
		closed: false,
		enc:    enc,
	}, nil
}

// Name returns the name of the file.
func (f *FileReader) Name() string {
	return f.info.Name()
}

// Stat returns the FileInfo structure describing file.
func (f *FileReader) Stat() os.FileInfo {
	return f.info
}

// SetDeadline sets the deadline for future Read, ReadAt, and Checksum calls. A
// zero value for t means those calls will not time out.
func (f *FileReader) SetDeadline(t time.Time) error {
	f.deadline = t
	if f.blockReader != nil {
		return f.blockReader.SetDeadline(t)
	}

	// Return the error at connection time.
	return nil
}

// Checksum returns HDFS's internal "MD5MD5CRC32C" checksum for a given file.
//
// Internally to HDFS, it works by calculating the MD5 of all the CRCs (which
// are stored alongside the data) for each block, and then calculating the MD5
// of all of those.
func (f *FileReader) Checksum() ([]byte, error) {
	if f.info.IsDir() {
		return nil, &os.PathError{
			"checksum",
			f.name,
			errors.New("is a directory"),
		}
	}

	if f.blocks == nil {
		err := f.getBlocks()
		if err != nil {
			return nil, err
		}
	}

	// Hadoop calculates this by writing the checksums out to a byte array, which
	// is automatically padded with zeroes out to the next  power of 2
	// (with a minimum of 32)... and then takes the MD5 of that array, including
	// the zeroes. This is pretty shady business, but we want to track
	// the 'hadoop fs -checksum' behavior if possible.
	paddedLength := 32
	totalLength := 0
	checksum := md5.New()

	for _, block := range f.blocks {
		d, err := f.client.wrapDatanodeDial(f.client.options.DatanodeDialFunc,
			block.GetBlockToken())
		if err != nil {
			return nil, err
		}

		cr := &transfer.ChecksumReader{
			Block:               block,
			UseDatanodeHostname: f.client.options.UseDatanodeHostname,
			DialFunc:            d,
		}

		err = cr.SetDeadline(f.deadline)
		if err != nil {
			return nil, err
		}

		blockChecksum, err := cr.ReadChecksum()
		if err != nil {
			return nil, err
		}

		checksum.Write(blockChecksum)
		totalLength += len(blockChecksum)
		if paddedLength < totalLength {
			paddedLength *= 2
		}
	}

	checksum.Write(make([]byte, paddedLength-totalLength))
	return checksum.Sum(nil), nil
}

// Seek implements io.Seeker.
//
// The seek is virtual - it starts a new block read at the new position.
func (f *FileReader) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, io.ErrClosedPipe
	}

	var off int64
	switch whence {
	case io.SeekStart:
		off = offset
	case io.SeekCurrent:
		off = f.offset + offset
	case io.SeekEnd:
		off = f.info.Size() + offset
	default:
		return f.offset, fmt.Errorf("invalid whence: %d", whence)
	}

	if off < 0 || off > f.fileLength() {
		return f.offset, fmt.Errorf("invalid resulting offset: %d", off)
	}

	if f.offset != off {
		f.offset = off

		// To make things simpler, we just destroy cipher.Stream (if any)
		// It will be recreated in Read()
		if f.enc != nil {
			f.enc.stream = nil
		}

		if f.blockReader != nil {
			// If the seek is within the next few chunks, it's much more
			// efficient to throw away a few bytes than to reconnect and start
			// a read at the new offset.
			err := f.blockReader.Skip(f.offset - f.blockReader.Offset)
			if err == nil {
				return f.offset, nil
			}

			// It isn't possible to seek within the current block, so reset such
			// that we can connect to the new block.
			f.blockReader.Close()
			f.blockReader = nil
		}
	}

	f.offset = off
	return f.offset, nil
}

// Read implements io.Reader.
func (f *FileReader) Read(b []byte) (int, error) {
	if f.closed {
		return 0, io.ErrClosedPipe
	}

	if f.info.IsDir() {
		return 0, &os.PathError{
			"read",
			f.name,
			errors.New("is a directory"),
		}
	}

	if f.blocks == nil {
		err := f.getBlocks()
		if err != nil {
			return 0, err
		}
	}

	if f.offset >= f.fileLength() {
		return 0, io.EOF
	}

	if len(b) == 0 {
		return 0, nil
	}

	for {
		if f.blockReader == nil {
			err := f.getNewBlockReader()
			if err != nil {
				return 0, err
			}
		}

		var n int
		var err error

		if f.enc != nil {
			if f.enc.stream == nil {
				f.enc.stream, err = aesCreateCTRStream(f.offset, f.enc)
				if err != nil {
					return 0, err
				}
			}
			n, err = cipher.StreamReader{S: f.enc.stream, R: f.blockReader}.Read(b)
		} else {
			n, err = f.blockReader.Read(b)
		}

		f.offset += int64(n)

		if err != nil && err != io.EOF {
			f.blockReader.Close()
			f.blockReader = nil
			return n, err
		} else if n > 0 {
			return n, nil
		}

		err = f.blockReader.Close()
		f.blockReader = nil
		if err != nil {
			return n, err
		}
	}
}

// ReadAt implements io.ReaderAt.
func (f *FileReader) ReadAt(b []byte, off int64) (int, error) {
	if f.closed {
		return 0, io.ErrClosedPipe
	}

	if off < 0 {
		return 0, &os.PathError{"readat", f.name, errors.New("negative offset")}
	}

	_, err := f.Seek(off, 0)
	if err != nil {
		return 0, err
	}

	n, err := io.ReadFull(f, b)

	// For some reason, os.File.ReadAt returns io.EOF in this case instead of
	// io.ErrUnexpectedEOF.
	if err == io.ErrUnexpectedEOF {
		err = io.EOF
	}

	return n, err
}

// Readdir reads the contents of the directory associated with file and returns
// a slice of up to n os.FileInfo values, as would be returned by Stat, in
// directory order. Subsequent calls on the same file will yield further
// os.FileInfos.
//
// If n > 0, Readdir returns at most n os.FileInfo values. In this case, if
// Readdir returns an empty slice, it will return a non-nil error explaining
// why. At the end of a directory, the error is io.EOF.
//
// If n <= 0, Readdir returns all the os.FileInfo from the directory in a single
// slice. In this case, if Readdir succeeds (reads all the way to the end of
// the directory), it returns the slice and a nil error. If it encounters an
// error before the end of the directory, Readdir returns the os.FileInfo read
// until that point and a non-nil error.
//
// The os.FileInfo values returned will not have block location attached to
// the struct returned by Sys(). To fetch that information, make a separate
// call to Stat.
//
// Note that making multiple calls to Readdir with a smallish n (as you might do
// with the os version) is slower than just requesting everything at once.
// That's because HDFS has no mechanism for limiting the number of entries
// returned; whatever extra entries it returns are simply thrown away.
func (f *FileReader) Readdir(n int) ([]os.FileInfo, error) {
	if f.closed {
		return nil, io.ErrClosedPipe
	}

	if !f.info.IsDir() {
		return nil, &os.PathError{
			"readdir",
			f.name,
			errors.New("the file is not a directory"),
		}
	}

	if n <= 0 {
		f.readdirLast = ""
	}

	res := make([]os.FileInfo, 0)
	for {
		batch, remaining, err := f.readdir()
		if err != nil {
			return nil, &os.PathError{"readdir", f.name, interpretException(err)}
		}

		if len(batch) > 0 {
			f.readdirLast = batch[len(batch)-1].Name()
		}

		res = append(res, batch...)
		if remaining == 0 || (n > 0 && len(res) >= n) {
			break
		}
	}

	if n > 0 {
		if len(res) == 0 {
			return nil, io.EOF
		}

		if len(res) > n {
			res = res[:n]
			f.readdirLast = res[len(res)-1].Name()
		}
	}

	return res, nil
}

func (f *FileReader) readdir() ([]os.FileInfo, int, error) {
	req := &hdfs.GetListingRequestProto{
		Src:          proto.String(f.name),
		StartAfter:   []byte(f.readdirLast),
		NeedLocation: proto.Bool(false),
	}
	resp := &hdfs.GetListingResponseProto{}

	err := f.client.namenode.Execute("getListing", req, resp)
	if err != nil {
		return nil, 0, err
	} else if resp.GetDirList() == nil {
		return nil, 0, os.ErrNotExist
	}

	list := resp.GetDirList().GetPartialListing()
	res := make([]os.FileInfo, 0, len(list))
	for _, status := range list {
		res = append(res, newFileInfo(status, ""))
	}

	remaining := int(resp.GetDirList().GetRemainingEntries())
	return res, remaining, nil
}

// Readdirnames reads and returns a slice of names from the directory f.
//
// If n > 0, Readdirnames returns at most n names. In this case, if Readdirnames
// returns an empty slice, it will return a non-nil error explaining why. At the
// end of a directory, the error is io.EOF.
//
// If n <= 0, Readdirnames returns all the names from the directory in a single
// slice. In this case, if Readdirnames succeeds (reads all the way to the end
// of the directory), it returns the slice and a nil error. If it encounters an
// error before the end of the directory, Readdirnames returns the names read
// until that point and a non-nil error.
func (f *FileReader) Readdirnames(n int) ([]string, error) {
	if f.closed {
		return nil, io.ErrClosedPipe
	}

	fis, err := f.Readdir(n)
	if err != nil {
		return nil, err
	}

	names := make([]string, 0, len(fis))
	for _, fi := range fis {
		names = append(names, fi.Name())
	}

	return names, nil
}

// Close implements io.Closer.
func (f *FileReader) Close() error {
	f.closed = true

	if f.blockReader != nil {
		return f.blockReader.Close()
	}

	return nil
}

// datanodeReplicaVisibleLength asks a datanode hosting the given block (which
// must be under construction) for its current visible length. It is the
// equivalent of DFSClient.readBlockLength in the Java client, and is what
// makes hflushed data readable before the file is closed: the namenode's view
// of the last block's length only updates on hsync or close.
func (c *Client) datanodeReplicaVisibleLength(block *hdfs.LocatedBlockProto) (int64, error) {
	var lastErr error

	for _, loc := range block.GetLocs() {
		var address string
		if c.options.UseDatanodeHostname {
			address = fmt.Sprintf("%s:%d", loc.GetId().GetHostName(), loc.GetId().GetIpcPort())
		} else {
			address = fmt.Sprintf("%s:%d", loc.GetId().GetIpAddr(), loc.GetId().GetIpcPort())
		}

		// Always pass the block token through. Mirroring the Java client
		// (Client.Connection: "try SASL if security is enabled or if the ugi
		// contains tokens"), the datanode IPC connection is SASL-
		// authenticated with the block token whenever one is available,
		// regardless of the cluster's authentication type. Block tokens are
		// present even on unsecure clusters, and on clusters with block
		// access tokens enabled the datanode requires the token identifier
		// to arrive via SASL for its access checks to pass. The handshake
		// falls back to an unauthenticated connection when the datanode
		// rejects SASL (block access tokens disabled).
		options := rpc.DatanodeConnectionOptions{
			Address:      address,
			User:         c.namenode.User,
			BlockToken:   block.GetBlockToken(),
			DialFunc:     c.options.DatanodeDialFunc,
			ReadTimeout:  c.options.NamenodeReadTimeout,
			WriteTimeout: c.options.NamenodeWriteTimeout,
		}

		conn, err := rpc.NewDatanodeConnection(options)
		if err != nil {
			lastErr = err
			continue
		}

		req := &hdfs.GetReplicaVisibleLengthRequestProto{
			Block: block.GetB(),
		}
		resp := &hdfs.GetReplicaVisibleLengthResponseProto{}

		err = conn.Execute("getReplicaVisibleLength", req, resp)
		conn.Close()
		if err != nil {
			lastErr = err
			continue
		}

		return int64(resp.GetLength()), nil
	}

	if lastErr == nil {
		lastErr = errors.New("no datanode locations for block")
	}

	return 0, lastErr
}

func (f *FileReader) getBlocks() error {
	req := &hdfs.GetBlockLocationsRequestProto{
		Src:    proto.String(f.name),
		Offset: proto.Uint64(0),
		Length: proto.Uint64(uint64(f.info.Size())),
	}
	resp := &hdfs.GetBlockLocationsResponseProto{}

	err := f.client.namenode.Execute("getBlockLocations", req, resp)
	if err != nil {
		return err
	}

	f.blocks = resp.GetLocations().GetBlocks()
	f.underConstruction = resp.GetLocations().GetUnderConstruction()

	// For a file under construction, the namenode doesn't know the length of
	// the last block (it only learns about it via hsync or when the file is
	// closed), so query the datanode directly, like the Java client does.
	if f.underConstruction && len(f.blocks) > 0 {
		last := f.blocks[len(f.blocks)-1]
		visible, err := f.client.datanodeReplicaVisibleLength(last)
		if err != nil {
			f.blocks = nil
			f.underConstruction = false
			return err
		}

		last.GetB().NumBytes = proto.Uint64(uint64(visible))
		f.ucLength = int64(last.GetOffset()) + visible
	}

	return nil
}

// fileLength returns the readable length of the file. For a file under
// construction, this includes the hflushed-but-not-finalized tail.
func (f *FileReader) fileLength() int64 {
	if f.ucLength > f.info.Size() {
		return f.ucLength
	}

	return f.info.Size()
}

func (f *FileReader) getNewBlockReader() error {
	off := uint64(f.offset)
	for _, block := range f.blocks {
		start := block.GetOffset()
		end := start + block.GetB().GetNumBytes()

		if start <= off && off < end {
			dialFunc, err := f.client.wrapDatanodeDial(
				f.client.options.DatanodeDialFunc,
				block.GetBlockToken())
			if err != nil {
				return err
			}

			f.blockReader = &transfer.BlockReader{
				ClientName:          f.client.namenode.ClientName,
				Block:               block,
				Offset:              int64(off - start),
				UseDatanodeHostname: f.client.options.UseDatanodeHostname,
				DialFunc:            dialFunc,
			}

			return f.SetDeadline(f.deadline)
		}
	}

	return errors.New("invalid offset")
}
