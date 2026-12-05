package hdfs

import (
	"os"
	"path"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// FileInfo implements os.FileInfo, and provides information about a file or
// directory in HDFS.
type FileInfo struct {
	name   string
	status *FileStatus
}

type FileStatus = hdfs.HdfsFileStatusProto

// Stat returns an os.FileInfo describing the named file or directory.
func (c *Client) Stat(name string) (os.FileInfo, error) {
	fi, err := c.getFileInfo(name)
	if err != nil {
		err = &os.PathError{"stat", name, interpretException(err)}
	}

	return fi, err
}

func (c *Client) getFileInfo(name string) (os.FileInfo, error) {
	req := &hdfs.GetFileInfoRequestProto{Src: proto.String(name)}
	resp := &hdfs.GetFileInfoResponseProto{}

	err := c.namenode.Execute("getFileInfo", req, resp)
	if err != nil {
		return nil, err
	}

	if resp.GetFs() == nil {
		return nil, os.ErrNotExist
	}

	return newFileInfo(resp.GetFs(), name), nil
}

func newFileInfo(status *hdfs.HdfsFileStatusProto, name string) *FileInfo {
	fi := &FileInfo{status: status}

	var fullName string
	if string(status.GetPath()) != "" {
		fullName = string(status.GetPath())
	} else {
		fullName = name
	}

	fi.name = path.Base(fullName)
	return fi
}

func (fi *FileInfo) Name() string {
	return fi.name
}

func (fi *FileInfo) Size() int64 {
	return int64(fi.status.GetLength())
}

func (fi *FileInfo) Mode() os.FileMode {
	perm := fi.status.GetPermission().GetPerm()
	mode := os.FileMode(perm & 0777)
	if perm&04000 != 0 {
		mode |= os.ModeSetuid
	}
	if perm&02000 != 0 {
		mode |= os.ModeSetgid
	}
	if perm&01000 != 0 {
		mode |= os.ModeSticky
	}
	if fi.IsDir() {
		mode |= os.ModeDir
	}
	if fi.IsSymlink() {
		mode |= os.ModeSymlink
	}

	return mode
}

func (fi *FileInfo) ModTime() time.Time {
	return time.Unix(0, int64(fi.status.GetModificationTime())*int64(time.Millisecond))
}

func (fi *FileInfo) IsDir() bool {
	return fi.status.GetFileType() == hdfs.HdfsFileStatusProto_IS_DIR
}

// Sys returns the raw *hadoop_hdfs.HdfsFileStatusProto message from the
// namenode.
func (fi *FileInfo) Sys() interface{} {
	return fi.status
}

// Owner returns the name of the user that owns the file or directory. It's not
// part of the os.FileInfo interface.
func (fi *FileInfo) Owner() string {
	return fi.status.GetOwner()
}

// OwnerGroup returns the name of the group that owns the file or directory.
// It's not part of the os.FileInfo interface.
func (fi *FileInfo) OwnerGroup() string {
	return fi.status.GetGroup()
}

// AccessTime returns the last time the file was accessed. It's not part of the
// os.FileInfo interface. Note that if access time tracking is disabled on the
// namenode (dfs.namenode.accesstime.precision = 0), this will always be the
// zero time.
func (fi *FileInfo) AccessTime() time.Time {
	return time.Unix(0, int64(fi.status.GetAccessTime())*int64(time.Millisecond))
}

// Replication returns the configured block replication factor for a file.
// It returns 0 for directories.
func (fi *FileInfo) Replication() int {
	return int(fi.status.GetBlockReplication())
}

// BlockSize returns the configured block size for a file, in bytes. It
// returns 0 for directories.
func (fi *FileInfo) BlockSize() int64 {
	return int64(fi.status.GetBlocksize())
}

// StoragePolicyID returns the block storage policy ID set on the path, or 0
// when the path does not specify one (BLOCK_STORAGE_POLICY_ID_UNSPECIFIED).
func (fi *FileInfo) StoragePolicyID() uint32 {
	return fi.status.GetStoragePolicy()
}

// IsSymlink returns true if the file is a symlink.
func (fi *FileInfo) IsSymlink() bool {
	return fi.status.GetFileType() == hdfs.HdfsFileStatusProto_IS_SYMLINK
}

// HasAcl returns true if the file or directory has extended ACL entries.
func (fi *FileInfo) HasAcl() bool {
	return fi.status.GetFlags()&uint32(hdfs.HdfsFileStatusProto_HAS_ACL) != 0
}

// IsErasureCoded returns true if the file is stored using an erasure coding
// policy instead of replication.
func (fi *FileInfo) IsErasureCoded() bool {
	return isErasureCodedStatus(fi.status)
}

// ErasureCodingPolicy returns the name of the erasure coding policy for the
// file, or "Replicated" if the file uses replication. This mirrors the value
// printed by `hadoop fs -ls -e` and `hadoop fs -count -e`.
func (fi *FileInfo) ErasureCodingPolicy() string {
	if policy := fi.status.GetEcPolicy(); policy != nil && policy.GetName() != "" {
		return policy.GetName()
	}

	return "Replicated"
}

func isErasureCodedStatus(status *FileStatus) bool {
	if status == nil {
		return false
	}

	// Directories can carry an erasure coding policy for their future
	// children, but their own data is not striped. Treating them as EC would
	// make it impossible to list or traverse them.
	if status.GetFileType() == hdfs.HdfsFileStatusProto_IS_DIR {
		return false
	}

	if status.GetEcPolicy() != nil {
		return true
	}

	return status.GetFlags()&uint32(hdfs.HdfsFileStatusProto_HAS_EC) != 0
}
