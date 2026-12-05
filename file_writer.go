package hdfs

import (
	"crypto/cipher"
	"errors"
	"os"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"github.com/colinmarc/hdfs/v2/internal/transfer"
	"google.golang.org/protobuf/proto"
)

var ErrReplicating = errors.New("replication in progress")

// IsErrReplicating returns true if the passed error is an os.PathError wrapping
// ErrReplicating.
func IsErrReplicating(err error) bool {
	pe, ok := err.(*os.PathError)
	return ok && pe.Err == ErrReplicating
}

// ErrWritePipelineFailed indicates that the datanode write pipeline failed and
// the file's last block is only partially replicated. A FileWriter that returns
// this error is permanently unusable: call Abandon (or remove the file) rather
// than Close, which would otherwise mark a truncated file as complete.
//
// Use IsErrWritePipelineFailed to test for it, since the error may be wrapped.
var ErrWritePipelineFailed = transfer.ErrWritePipelineFailed

// IsErrWritePipelineFailed reports whether err, or any error it wraps, is a
// write pipeline failure.
func IsErrWritePipelineFailed(err error) bool {
	return errors.Is(err, transfer.ErrWritePipelineFailed)
}

// A FileWriter represents a writer for an open file in HDFS. It implements
// Writer and Closer, and can only be used for writes. For reads, see
// FileReader and Client.Open.
type FileWriter struct {
	client      *Client
	name        string
	replication int
	blockSize   int64
	fileId      *uint64
	offset      int64

	blockWriter *transfer.BlockWriter
	deadline    time.Time

	// Key and IV for transparent encryption support.
	enc *transparentEncryptionInfo

	// failure is set once a write pipeline fails. While non-nil, Write, Flush
	// and Close fail fast, and Close never asks the namenode to complete the
	// file (which would leave a truncated file that looks healthy).
	failure error
	// abandoned is set after Abandon succeeds; the writer is then unusable.
	abandoned bool
}

// Create opens a new file in HDFS with the default replication, block size,
// and permissions (0644), and returns an io.WriteCloser for writing
// to it. Because of the way that HDFS writes are buffered and acknowledged
// asynchronously, it is very important that Close is called after all data has
// been written.
func (c *Client) Create(name string) (*FileWriter, error) {
	_, err := c.getFileInfo(name)
	err = interpretException(err)
	if err == nil {
		return nil, &os.PathError{"create", name, os.ErrExist}
	} else if !os.IsNotExist(err) {
		return nil, &os.PathError{"create", name, err}
	}

	defaults, err := c.fetchDefaults()
	if err != nil {
		return nil, err
	}

	replication := int(defaults.GetReplication())
	blockSize := int64(defaults.GetBlockSize())
	return c.CreateFile(name, replication, blockSize, 0644)
}

// CreateWithOverwrite opens a file in HDFS with the default replication,
// block size, and permissions (0644), truncating and overwriting name if it
// already exists. Unlike Create, an existing destination is not an error.
//
// The truncation is performed atomically by the namenode (CREATE|OVERWRITE),
// matching `hdfs dfs -put -f`; callers do not need to remove the old file
// first. As with Create, Close must be called after all data has been written.
func (c *Client) CreateWithOverwrite(name string) (*FileWriter, error) {
	defaults, err := c.fetchDefaults()
	if err != nil {
		return nil, err
	}

	replication := int(defaults.GetReplication())
	blockSize := int64(defaults.GetBlockSize())
	return c.createFileWithFlag(name, replication, blockSize, 0644,
		uint32(hdfs.CreateFlagProto_CREATE|hdfs.CreateFlagProto_OVERWRITE))
}

// CreateFile opens a new file in HDFS with the given replication, block size,
// and permissions, and returns an io.WriteCloser for writing to it. Because of
// the way that HDFS writes are buffered and acknowledged asynchronously, it is
// very important that Close is called after all data has been written.
func (c *Client) CreateFile(name string, replication int, blockSize int64, perm os.FileMode) (*FileWriter, error) {
	return c.createFileWithFlag(name, replication, blockSize, perm,
		uint32(hdfs.CreateFlagProto_CREATE))
}

// CreateOptions controls Client.CreateWithOptions.
type CreateOptions struct {
	// Overwrite truncates and replaces an existing file atomically.
	Overwrite bool
	// LazyPersist asks the datanodes to persist the file lazily and forces a
	// replication factor of 1, like `hadoop fs -put -l`.
	LazyPersist bool
	// Replication is the desired replication factor. Zero means the
	// namenode's default (or 1 when LazyPersist is set).
	Replication int
	// BlockSize is the desired block size. Zero means the namenode's default.
	BlockSize int64
	// Perm is the permission mode. Zero means 0644.
	Perm os.FileMode
}

// CreateWithOptions opens a new file in HDFS with the given options. Close must
// be called after all data has been written.
func (c *Client) CreateWithOptions(name string, opts CreateOptions) (*FileWriter, error) {
	if opts.Perm == 0 {
		opts.Perm = 0644
	}

	defaults, err := c.fetchDefaults()
	if err != nil {
		return nil, err
	}

	if opts.Replication == 0 {
		opts.Replication = int(defaults.GetReplication())
	}
	if opts.BlockSize == 0 {
		opts.BlockSize = int64(defaults.GetBlockSize())
	}

	flag := uint32(hdfs.CreateFlagProto_CREATE)
	storagePolicy := ""
	if opts.Overwrite {
		flag |= uint32(hdfs.CreateFlagProto_OVERWRITE)
	} else {
		// Match Create's behavior: report an existing file as os.ErrExist
		// before asking the namenode to create it.
		_, err := c.getFileInfo(name)
		err = interpretException(err)
		if err == nil {
			return nil, &os.PathError{"create", name, os.ErrExist}
		} else if !os.IsNotExist(err) {
			return nil, &os.PathError{"create", name, err}
		}
	}

	if opts.LazyPersist {
		flag |= uint32(hdfs.CreateFlagProto_LAZY_PERSIST)
		opts.Replication = 1
		storagePolicy = "LAZY_PERSIST"
	}

	return c.createFileWithOptions(name, opts.Replication, opts.BlockSize,
		opts.Perm, flag, storagePolicy)
}

func (c *Client) createFileWithFlag(name string, replication int, blockSize int64, perm os.FileMode, createFlag uint32) (*FileWriter, error) {
	return c.createFileWithOptions(name, replication, blockSize, perm, createFlag, "")
}

func (c *Client) createFileWithOptions(name string, replication int, blockSize int64, perm os.FileMode, createFlag uint32, storagePolicy string) (*FileWriter, error) {
	createReq := &hdfs.CreateRequestProto{
		Src:                   proto.String(name),
		Masked:                &hdfs.FsPermissionProto{Perm: proto.Uint32(uint32(perm))},
		ClientName:            proto.String(c.namenode.ClientName),
		CreateFlag:            proto.Uint32(createFlag),
		CreateParent:          proto.Bool(false),
		Replication:           proto.Uint32(uint32(replication)),
		BlockSize:             proto.Uint64(uint64(blockSize)),
		CryptoProtocolVersion: []hdfs.CryptoProtocolVersionProto{hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES},
	}
	if storagePolicy != "" {
		createReq.StoragePolicy = proto.String(storagePolicy)
	}

	createResp := &hdfs.CreateResponseProto{}

	err := c.namenode.Execute("create", createReq, createResp)
	if err != nil {
		return nil, &os.PathError{"create", name, interpretCreateException(err)}
	}

	if isErasureCodedStatus(createResp.GetFs()) {
		c.Remove(name)
		return nil, &os.PathError{"create", name, ErrErasureCoded}
	}

	var enc *transparentEncryptionInfo
	if createResp.GetFs().GetFileEncryptionInfo() != nil {
		enc, err = c.kmsGetKey(createResp.GetFs().GetFileEncryptionInfo())
		if err != nil {
			c.Remove(name)
			return nil, &os.PathError{"create", name, err}
		}
	}

	return &FileWriter{
		client:      c,
		name:        name,
		replication: replication,
		blockSize:   blockSize,
		fileId:      createResp.Fs.FileId,
		enc:         enc,
	}, nil
}

// Append opens an existing file in HDFS and returns an io.WriteCloser for
// writing to it. Because of the way that HDFS writes are buffered and
// acknowledged asynchronously, it is very important that Close is called after
// all data has been written.
func (c *Client) Append(name string) (*FileWriter, error) {
	info, err := c.getFileInfo(name)
	if err != nil {
		return nil, &os.PathError{"append", name, interpretException(err)}
	}

	if fi, ok := info.(*FileInfo); ok && fi.IsErasureCoded() {
		return nil, &os.PathError{"append", name, ErrErasureCoded}
	}

	appendReq := &hdfs.AppendRequestProto{
		Src:        proto.String(name),
		ClientName: proto.String(c.namenode.ClientName),
	}
	appendResp := &hdfs.AppendResponseProto{}

	err = c.namenode.Execute("append", appendReq, appendResp)
	if err != nil {
		return nil, &os.PathError{"append", name, interpretException(err)}
	}

	var enc *transparentEncryptionInfo
	if appendResp.GetStat().GetFileEncryptionInfo() != nil {
		enc, err = c.kmsGetKey(appendResp.GetStat().GetFileEncryptionInfo())
		if err != nil {
			return nil, &os.PathError{"append", name, err}
		}
	}

	f := &FileWriter{
		client:      c,
		name:        name,
		replication: int(appendResp.Stat.GetBlockReplication()),
		blockSize:   int64(appendResp.Stat.GetBlocksize()),
		fileId:      appendResp.Stat.FileId,
		offset:      int64(*appendResp.Stat.Length),
		enc:         enc,
	}

	// This returns nil if there are no blocks (it's an empty file) or if the
	// last block is full (so we have to start a fresh block).
	block := appendResp.GetBlock()
	if block == nil {
		return f, nil
	}

	dialFunc, err := f.client.wrapDatanodeDial(
		f.client.options.DatanodeDialFunc,
		block.GetBlockToken())
	if err != nil {
		return nil, err
	}

	f.blockWriter = &transfer.BlockWriter{
		ClientName:          f.client.namenode.ClientName,
		Block:               block,
		BlockSize:           f.blockSize,
		Offset:              int64(block.B.GetNumBytes()),
		Append:              true,
		UseDatanodeHostname: f.client.options.UseDatanodeHostname,
		DialFunc:            dialFunc,
	}
	f.applyRecoveryOptions(f.blockWriter)

	err = f.blockWriter.SetDeadline(f.deadline)
	if err != nil {
		return nil, err
	}

	return f, nil
}

// CreateEmptyFile creates a empty file at the given name, with the
// permissions 0644.
func (c *Client) CreateEmptyFile(name string) error {
	f, err := c.Create(name)
	if err != nil {
		return err
	}

	return f.Close()
}

// SetDeadline sets the deadline for future Write, Flush, and Close calls. A
// zero value for t means those calls will not time out.
//
// Note that because of buffering, Write calls that do not result in a blocking
// network call may still succeed after the deadline.
func (f *FileWriter) SetDeadline(t time.Time) error {
	f.deadline = t
	if f.blockWriter != nil {
		return f.blockWriter.SetDeadline(t)
	}

	// Return the error at connection time.
	return nil
}

// Write implements io.Writer for writing to a file in HDFS. Internally, it
// writes data to an internal buffer first, and then later out to HDFS. Because
// of this, it is important that Close is called after all data has been
// written.
func (f *FileWriter) Write(b []byte) (int, error) {
	if f.abandoned {
		return 0, &os.PathError{Op: "write", Path: f.name, Err: os.ErrClosed}
	}
	if f.failure != nil {
		return 0, f.failure
	}

	if f.blockWriter == nil {
		if err := f.startNewBlock(); err != nil {
			return 0, f.recordFailure(err)
		}
	}

	off := 0
	for off < len(b) {
		var n int
		var err error

		if f.enc != nil {
			if f.enc.stream == nil {
				f.enc.stream, err = aesCreateCTRStream(f.offset, f.enc)
				if err != nil {
					return 0, err
				}
			}
			n, err = cipher.StreamWriter{S: f.enc.stream, W: f.blockWriter}.Write(b[off:])
			// If blockWriter writes less than expected bytes,
			// we must recreate stream chipher, since it's internal counter goes forward.
			if n != len(b[off:]) {
				f.enc.stream = nil
			}
		} else {
			n, err = f.blockWriter.Write(b[off:])
		}
		off += n
		f.offset += int64(n)
		if err == transfer.ErrEndOfBlock {
			err = f.startNewBlock()
		}

		if err != nil {
			return off, f.recordFailure(err)
		}
	}

	return off, nil
}

// Flush flushes any buffered data out to the datanodes. Note that this does
// NOT make the data visible to other readers (it is not the equivalent of
// hflush): the packets are sent without the SyncBlock flag and the pipeline's
// acknowledgements are not waited for, so the namenode still reports the old
// file length. For hflush semantics, use Sync. Even immediately after a call
// to Flush, it is still necessary to call Close once all data has been
// written.
func (f *FileWriter) Flush() error {
	if f.abandoned {
		return &os.PathError{Op: "flush", Path: f.name, Err: os.ErrClosed}
	}
	if f.failure != nil {
		return f.failure
	}

	if f.blockWriter != nil {
		return f.recordFailure(f.blockWriter.Flush())
	}

	return nil
}

// Sync makes all data written to the file so far visible to new readers. It
// is the equivalent of hflush in the HDFS Java client: buffered data is sent
// to the datanodes with the SyncBlock flag set, and Sync blocks until the
// entire write pipeline has acknowledged it. Unlike Flush, it may block on
// the network, and can return a timeout error if a deadline has been set.
//
// Note that Sync does not call the namenode's fsync RPC (i.e. it is hflush,
// not hsync): the data is acknowledged by all datanodes and visible to new
// readers (this library's FileReader queries the datanode for the visible
// length of the last block, like the Java client does), but the namenode's
// view of the file length — as returned by Stat, for example — only updates
// on Hsync or Close. For fsync semantics, use Hsync.
//
// Even immediately after a call to Sync, it is still necessary to call Close
// once all data has been written.
func (f *FileWriter) Sync() error {
	if f.abandoned {
		return &os.PathError{Op: "sync", Path: f.name, Err: os.ErrClosed}
	}
	if f.failure != nil {
		return f.failure
	}

	if f.blockWriter != nil {
		return f.recordFailure(f.blockWriter.Sync())
	}

	return nil
}

// Close closes the file, writing any remaining data out to disk and waiting
// for acknowledgements from the datanodes. It is important that Close is called
// after all data has been written.
//
// If the datanodes have acknowledged all writes but not yet to the namenode,
// it can return ErrReplicating (wrapped in an os.PathError). This indicates
// that all data has been written, but the lease is still open for the file.
// It is safe in this case to either ignore the error (and let the lease expire
// on its own) or to call Close multiple times until it completes without an
// error. The Java client, for context, always chooses to retry, with
// exponential backoff.
//
// If the write pipeline failed, Close returns an error wrapping
// ErrWritePipelineFailed and deliberately does NOT complete the file: the last
// block is only partially replicated. Call Abandon to drop the incomplete
// block, then remove the file or retry with a fresh writer.
func (f *FileWriter) Close() error {
	if f.abandoned {
		return &os.PathError{Op: "close", Path: f.name, Err: os.ErrClosed}
	}
	// A failed pipeline must never be "completed". The last block is only
	// partially replicated, so asking the namenode to complete the file would
	// produce a truncated file that looks healthy.
	if f.failure != nil {
		return f.failure
	}

	var lastBlock *hdfs.ExtendedBlockProto
	if f.blockWriter != nil {
		lastBlock = f.blockWriter.Block.GetB()

		// Close the blockWriter, flushing any buffered packets.
		err := f.finalizeBlock()
		if err != nil {
			return f.recordFailure(err)
		}
	}

	completeReq := &hdfs.CompleteRequestProto{
		Src:        proto.String(f.name),
		ClientName: proto.String(f.client.namenode.ClientName),
		Last:       lastBlock,
		FileId:     f.fileId,
	}
	completeResp := &hdfs.CompleteResponseProto{}

	err := f.client.namenode.Execute("complete", completeReq, completeResp)
	if err != nil {
		return &os.PathError{"create", f.name, err}
	} else if completeResp.GetResult() == false {
		return &os.PathError{"create", f.name, ErrReplicating}
	}

	return nil
}

// Hsync makes all data written to the file so far visible to new readers and
// persists the file's length on the namenode. It is the equivalent of hsync in
// the HDFS Java client: like Sync, it sends buffered data to the datanodes
// with the SyncBlock flag set and waits for the entire write pipeline to
// acknowledge it; in addition, it calls the namenode's fsync RPC, so the new
// file length is recorded durably (surviving a namenode restart) and visible
// to Stat immediately.
//
// Like Sync, it may block on the network, and can return a timeout error if a
// deadline has been set. Even immediately after a call to Hsync, it is still
// necessary to call Close once all data has been written.
func (f *FileWriter) Hsync() error {
	if f.abandoned {
		return &os.PathError{Op: "hsync", Path: f.name, Err: os.ErrClosed}
	}
	if f.failure != nil {
		return f.failure
	}

	if f.blockWriter != nil {
		if err := f.recordFailure(f.blockWriter.Sync()); err != nil {
			return err
		}
	}

	// Persist the length of the under-construction block on the namenode.
	// A value of -1 (the proto's default) means "unknown": there is no open
	// block, so the namenode keeps the last known file length. This mirrors
	// the Java client's behavior (HDFS-9478).
	lastBlockLength := int64(-1)
	if f.blockWriter != nil {
		lastBlockLength = f.blockWriter.Offset
	}

	req := &hdfs.FsyncRequestProto{
		Src:             proto.String(f.name),
		Client:          proto.String(f.client.namenode.ClientName),
		LastBlockLength: proto.Int64(lastBlockLength),
		FileId:          f.fileId,
	}
	resp := &hdfs.FsyncResponseProto{}

	err := f.client.namenode.Execute("fsync", req, resp)
	if err != nil {
		return &os.PathError{Op: "hsync", Path: f.name, Err: interpretException(err)}
	}

	return nil
}

// recordFailure marks the writer unusable when err is a pipeline failure, and
// returns err unchanged so call sites can simply wrap their returns with it.
func (f *FileWriter) recordFailure(err error) error {
	if err != nil && f.failure == nil && errors.Is(err, transfer.ErrWritePipelineFailed) {
		f.failure = err
	}

	return err
}

// Abandon gives up the block currently being written, rolling the file back to
// the last fully finalized block. It is meant to be called after Write, Flush
// or Close returns an error wrapping ErrWritePipelineFailed.
//
// The namenode drops the incomplete block, so no partially replicated data is
// left in the file. The file itself stays under construction (its lease is
// still held by this client); the caller can Append again on the same Client,
// call Client.RecoverLease to close it, or Client.Remove to delete it.
//
// Local state is discarded before the namenode call, so if Abandon itself
// fails the block may still be registered on the namenode until the lease is
// recovered or expires.
//
// After a successful Abandon the FileWriter is permanently unusable.
func (f *FileWriter) Abandon() error {
	if f.abandoned {
		return &os.PathError{Op: "abandon", Path: f.name, Err: os.ErrClosed}
	}
	if f.blockWriter == nil {
		return &os.PathError{Op: "abandon", Path: f.name, Err: errors.New("no block in flight to abandon")}
	}

	// Drop local state first so no socket or goroutine survives, even if the
	// namenode rejects the request.
	block := f.blockWriter.Block.GetB()
	f.blockWriter.Abort()
	f.blockWriter = nil

	req := &hdfs.AbandonBlockRequestProto{
		B:      block,
		Src:    proto.String(f.name),
		Holder: proto.String(f.client.namenode.ClientName),
		FileId: f.fileId,
	}
	resp := &hdfs.AbandonBlockResponseProto{}

	if err := f.client.namenode.Execute("abandonBlock", req, resp); err != nil {
		return &os.PathError{Op: "abandon", Path: f.name, Err: interpretException(err)}
	}

	f.abandoned = true
	f.failure = nil
	return nil
}

func (f *FileWriter) startNewBlock() error {
	var previous *hdfs.ExtendedBlockProto
	if f.blockWriter != nil {
		previous = f.blockWriter.Block.GetB()

		// TODO: We don't actually need to wait for previous blocks to ack before
		// continuing.
		err := f.finalizeBlock()
		if err != nil {
			return err
		}
	}

	addBlockReq := &hdfs.AddBlockRequestProto{
		Src:        proto.String(f.name),
		ClientName: proto.String(f.client.namenode.ClientName),
		Previous:   previous,
		FileId:     f.fileId,
	}
	addBlockResp := &hdfs.AddBlockResponseProto{}

	err := f.client.namenode.Execute("addBlock", addBlockReq, addBlockResp)
	if err != nil {
		return &os.PathError{"create", f.name, interpretException(err)}
	}

	block := addBlockResp.GetBlock()
	dialFunc, err := f.client.wrapDatanodeDial(
		f.client.options.DatanodeDialFunc, block.GetBlockToken())
	if err != nil {
		return err
	}

	f.blockWriter = &transfer.BlockWriter{
		ClientName:          f.client.namenode.ClientName,
		Block:               block,
		BlockSize:           f.blockSize,
		UseDatanodeHostname: f.client.options.UseDatanodeHostname,
		DialFunc:            dialFunc,
	}
	f.applyRecoveryOptions(f.blockWriter)

	return f.blockWriter.SetDeadline(f.deadline)
}

// applyRecoveryOptions turns on pipeline recovery for the block writer when
// the client is configured for it.
func (f *FileWriter) applyRecoveryOptions(bw *transfer.BlockWriter) {
	if !f.client.options.DatanodeRecovery {
		return
	}

	bw.Recover = true
	bw.RecoveryStampFunc = f.recoveryStampFunc()
}

// recoveryStampFunc returns the callback BlockWriter uses before a recovery
// handshake: it asks the namenode for a fresh generation stamp (and access
// token) via updateBlockForPipeline, the same RPC the Java client uses to
// roll the generation stamp forward during pipeline recovery.
func (f *FileWriter) recoveryStampFunc() func(*hdfs.ExtendedBlockProto) (*hdfs.LocatedBlockProto, error) {
	return func(block *hdfs.ExtendedBlockProto) (*hdfs.LocatedBlockProto, error) {
		req := &hdfs.UpdateBlockForPipelineRequestProto{
			Block:      block,
			ClientName: proto.String(f.client.namenode.ClientName),
		}
		resp := &hdfs.UpdateBlockForPipelineResponseProto{}

		if err := f.client.namenode.Execute("updateBlockForPipeline", req, resp); err != nil {
			return nil, err
		}

		return resp.GetBlock(), nil
	}
}

func (f *FileWriter) finalizeBlock() error {
	err := f.blockWriter.Close()
	if err != nil {
		return err
	}

	// Finalize the block on the namenode.
	lastBlock := f.blockWriter.Block.GetB()
	lastBlock.NumBytes = proto.Uint64(uint64(f.blockWriter.Offset))
	updateReq := &hdfs.UpdateBlockForPipelineRequestProto{
		Block:      lastBlock,
		ClientName: proto.String(f.client.namenode.ClientName),
	}
	updateResp := &hdfs.UpdateBlockForPipelineResponseProto{}

	err = f.client.namenode.Execute("updateBlockForPipeline", updateReq, updateResp)
	if err != nil {
		return err
	}

	f.blockWriter = nil
	return nil
}
