package hdfs

import (
	"os"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// QuotaUsage represents the quota and usage of a path, broken down by storage
// type. Unlike ContentSummary, it does not include the number of files and
// directories, and it is what `hadoop fs -count -q -t <type>` is based on.
type QuotaUsage struct {
	name  string
	usage *hdfs.QuotaUsageProto
}

// StorageTypeQuota is the quota and consumption for one storage type.
type StorageTypeQuota struct {
	// Quota is the configured quota in bytes, or -1 when no quota is set for
	// the storage type.
	Quota int64
	// Consumed is the number of bytes consumed by the storage type.
	Consumed int64
}

// GetQuotaUsage returns the quota usage of the named file or directory. The
// usage covers the entire tree rooted at the named path.
func (c *Client) GetQuotaUsage(name string) (*QuotaUsage, error) {
	req := &hdfs.GetQuotaUsageRequestProto{Path: proto.String(name)}
	resp := &hdfs.GetQuotaUsageResponseProto{}

	err := c.namenode.Execute("getQuotaUsage", req, resp)
	if err != nil {
		return nil, &os.PathError{"quota usage", name, interpretException(err)}
	}

	return &QuotaUsage{name, resp.GetUsage()}, nil
}

// FileAndDirectoryCount returns the combined number of files and directories
// under the named path.
func (q *QuotaUsage) FileAndDirectoryCount() int64 {
	return int64(q.usage.GetFileAndDirectoryCount())
}

// Quota returns the configured name quota, or -1 when none is set.
func (q *QuotaUsage) Quota() int64 {
	return int64(q.usage.GetQuota())
}

// SpaceConsumed returns the total space consumed, including replicas.
func (q *QuotaUsage) SpaceConsumed() int64 {
	return int64(q.usage.GetSpaceConsumed())
}

// SpaceQuota returns the configured space quota, or -1 when none is set.
func (q *QuotaUsage) SpaceQuota() int64 {
	return int64(q.usage.GetSpaceQuota())
}

// TypeQuota returns the quota and consumption for a storage type (for example
// "DISK", "SSD", or "ARCHIVE"). Quota is -1 when no quota is set for that
// storage type, matching Hadoop's QuotaUsage.getTypeQuota.
func (q *QuotaUsage) TypeQuota(storageType string) (quota int64, consumed int64) {
	quota = -1

	infos := q.usage.GetTypeQuotaInfos()
	if infos == nil {
		return quota, 0
	}

	for _, info := range infos.GetTypeQuotaInfo() {
		if storageTypeName(info.GetType()) == storageType {
			return int64(info.GetQuota()), int64(info.GetConsumed())
		}
	}

	return quota, 0
}
