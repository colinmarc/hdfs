package hdfs

import (
	"os"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// RecoverLease recovers the lease on the named file. HDFS files are leased to
// the client that created or last appended to them; if that client dies
// without closing the file, the file stays under construction and cannot be
// written by another client.
//
// RecoverLease asks the namenode to force-release the lease and close the
// file, even if the original client is still alive. It returns true if the
// file is already closed or the lease was recovered successfully. If the last
// block still needs recovery, the namenode starts that recovery and returns
// false; the call should then be retried until it returns true. The file must
// be writable by the current client.
func (c *Client) RecoverLease(name string) (bool, error) {
	req := &hdfs.RecoverLeaseRequestProto{
		Src:        proto.String(name),
		ClientName: proto.String(c.namenode.ClientName),
	}
	resp := &hdfs.RecoverLeaseResponseProto{}

	err := c.namenode.Execute("recoverLease", req, resp)
	if err != nil {
		return false, &os.PathError{"recover lease", name, interpretException(err)}
	}

	return resp.GetResult(), nil
}
