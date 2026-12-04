package hdfs

import (
	"os"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// AccessMode is the type of access checked by Client.CheckAccess.
type AccessMode int

const (
	// AccessRead checks read permission.
	AccessRead AccessMode = iota
	// AccessWrite checks write permission.
	AccessWrite
)

// CheckAccess asks the namenode whether the current user may access the named
// path with the given mode. It returns nil when access is allowed and an
// *os.PathError otherwise, matching the behavior of `hadoop fs -test -r/-w`.
func (c *Client) CheckAccess(name string, mode AccessMode) error {
	action := hdfs.AclEntryProto_READ
	if mode == AccessWrite {
		action = hdfs.AclEntryProto_WRITE
	}

	req := &hdfs.CheckAccessRequestProto{
		Path: proto.String(name),
		Mode: action.Enum(),
	}
	resp := &hdfs.CheckAccessResponseProto{}

	err := c.namenode.Execute("checkAccess", req, resp)
	if err != nil {
		return &os.PathError{"access", name, interpretException(err)}
	}

	return nil
}
