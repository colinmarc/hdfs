package hdfs

import (
	"fmt"
	"strings"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// BlockStoragePolicy describes an HDFS block storage policy, mirroring the
// output of `hdfs storagepolicies -listPolicies`.
type BlockStoragePolicy struct {
	ID                   uint32
	Name                 string
	StorageTypes         []string
	CreationFallbacks    []string
	ReplicationFallbacks []string
}

// String formats the policy the way Hadoop's BlockStoragePolicy does.
func (p BlockStoragePolicy) String() string {
	return fmt.Sprintf("BlockStoragePolicy{%s:%d, storageTypes=%s, creationFallbacks=%s, replicationFallbacks=%s}",
		p.Name, p.ID, formatStorageTypeList(p.StorageTypes),
		formatStorageTypeList(p.CreationFallbacks), formatStorageTypeList(p.ReplicationFallbacks))
}

func formatStorageTypeList(types []string) string {
	return "[" + strings.Join(types, ", ") + "]"
}

// GetStoragePolicies returns all block storage policies defined on the
// namenode.
func (c *Client) GetStoragePolicies() ([]BlockStoragePolicy, error) {
	req := &hdfs.GetStoragePoliciesRequestProto{}
	resp := &hdfs.GetStoragePoliciesResponseProto{}

	err := c.namenode.Execute("getStoragePolicies", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	policies := make([]BlockStoragePolicy, 0, len(resp.GetPolicies()))
	for _, policy := range resp.GetPolicies() {
		policies = append(policies, blockStoragePolicyFromProto(policy))
	}

	return policies, nil
}

// GetStoragePolicy returns the block storage policy that applies to the named
// path.
func (c *Client) GetStoragePolicy(name string) (*BlockStoragePolicy, error) {
	req := &hdfs.GetStoragePolicyRequestProto{Path: proto.String(name)}
	resp := &hdfs.GetStoragePolicyResponseProto{}

	err := c.namenode.Execute("getStoragePolicy", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	policy := blockStoragePolicyFromProto(resp.GetStoragePolicy())
	return &policy, nil
}

func blockStoragePolicyFromProto(policy *hdfs.BlockStoragePolicyProto) BlockStoragePolicy {
	return BlockStoragePolicy{
		ID:                   policy.GetPolicyId(),
		Name:                 policy.GetName(),
		StorageTypes:         storageTypesFromProto(policy.GetCreationPolicy()),
		CreationFallbacks:    storageTypesFromProto(policy.GetCreationFallbackPolicy()),
		ReplicationFallbacks: storageTypesFromProto(policy.GetReplicationFallbackPolicy()),
	}
}

func storageTypesFromProto(types *hdfs.StorageTypesProto) []string {
	if types == nil {
		return nil
	}

	result := make([]string, 0, len(types.GetStorageTypes()))
	for _, storageType := range types.GetStorageTypes() {
		result = append(result, storageTypeName(storageType))
	}

	return result
}

// storageTypeName maps the wire enum to its Hadoop name. NVDIMM (value 6) was
// added in Hadoop 3.4 and is not present in the vendored proto, so unknown
// values are mapped by number instead of relying on the generated String.
func storageTypeName(storageType hdfs.StorageTypeProto) string {
	switch int32(storageType) {
	case 1:
		return "DISK"
	case 2:
		return "SSD"
	case 3:
		return "ARCHIVE"
	case 4:
		return "RAM_DISK"
	case 5:
		return "PROVIDED"
	case 6:
		return "NVDIMM"
	default:
		return storageType.String()
	}
}
