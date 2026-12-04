package hdfs

import (
	"errors"
	"os"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// Concat concatenates the source files into the target file, matching
// `hadoop fs -concat`. The target and all sources must be in the same
// directory and use compatible block sizes; the sources are removed by the
// namenode as part of the operation.
func (c *Client) Concat(target string, sources []string) error {
	if len(sources) == 0 {
		return &os.PathError{"concat", target, errors.New("no source files")}
	}

	req := &hdfs.ConcatRequestProto{
		Trg:  proto.String(target),
		Srcs: sources,
	}
	resp := &hdfs.ConcatResponseProto{}

	err := c.namenode.Execute("concat", req, resp)
	if err != nil {
		return &os.PathError{"concat", target, interpretException(err)}
	}

	return nil
}
