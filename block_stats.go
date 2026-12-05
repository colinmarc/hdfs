package hdfs

import (
	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
)

// ReplicatedBlockStats describes the state of replicated blocks on the
// cluster. It mirrors HDFS's ReplicatedBlockStats.
type ReplicatedBlockStats struct {
	LowRedundancy                  uint64
	CorruptBlocks                  uint64
	MissingBlocks                  uint64
	MissingReplOneBlocks           uint64
	BlocksInFuture                 uint64
	PendingDeletionBlocks          uint64
	HighestPrioLowRedundancyBlocks uint64
	// HasHighestPrioLowRedundancyBlocks reports whether the namenode included
	// the field (Hadoop 3.x always does).
	HasHighestPrioLowRedundancyBlocks bool
}

// ECBlockGroupStats describes the state of erasure coded block groups on the
// cluster. It mirrors HDFS's ECBlockGroupStats.
type ECBlockGroupStats struct {
	LowRedundancy                  uint64
	CorruptBlockGroups             uint64
	MissingBlockGroups             uint64
	BlocksInFuture                 uint64
	PendingDeletionBlocks          uint64
	HighestPrioLowRedundancyBlocks uint64
	// HasHighestPrioLowRedundancyBlocks reports whether the namenode included
	// the field (Hadoop 3.x always does).
	HasHighestPrioLowRedundancyBlocks bool
}

// GetReplicatedBlockStats returns statistics about replicated blocks.
func (c *Client) GetReplicatedBlockStats() (ReplicatedBlockStats, error) {
	req := &hdfs.GetFsReplicatedBlockStatsRequestProto{}
	resp := &hdfs.GetFsReplicatedBlockStatsResponseProto{}

	err := c.namenode.Execute("getFsReplicatedBlockStats", req, resp)
	if err != nil {
		return ReplicatedBlockStats{}, interpretException(err)
	}

	return ReplicatedBlockStats{
		LowRedundancy:                     resp.GetLowRedundancy(),
		CorruptBlocks:                     resp.GetCorruptBlocks(),
		MissingBlocks:                     resp.GetMissingBlocks(),
		MissingReplOneBlocks:              resp.GetMissingReplOneBlocks(),
		BlocksInFuture:                    resp.GetBlocksInFuture(),
		PendingDeletionBlocks:             resp.GetPendingDeletionBlocks(),
		HighestPrioLowRedundancyBlocks:    resp.GetHighestPrioLowRedundancyBlocks(),
		HasHighestPrioLowRedundancyBlocks: resp.HighestPrioLowRedundancyBlocks != nil,
	}, nil
}

// GetECBlockGroupStats returns statistics about erasure coded block groups.
func (c *Client) GetECBlockGroupStats() (ECBlockGroupStats, error) {
	req := &hdfs.GetFsECBlockGroupStatsRequestProto{}
	resp := &hdfs.GetFsECBlockGroupStatsResponseProto{}

	err := c.namenode.Execute("getFsECBlockGroupStats", req, resp)
	if err != nil {
		return ECBlockGroupStats{}, interpretException(err)
	}

	return ECBlockGroupStats{
		LowRedundancy:                     resp.GetLowRedundancy(),
		CorruptBlockGroups:                resp.GetCorruptBlocks(),
		MissingBlockGroups:                resp.GetMissingBlocks(),
		BlocksInFuture:                    resp.GetBlocksInFuture(),
		PendingDeletionBlocks:             resp.GetPendingDeletionBlocks(),
		HighestPrioLowRedundancyBlocks:    resp.GetHighestPrioLowRedundancyBlocks(),
		HasHighestPrioLowRedundancyBlocks: resp.HighestPrioLowRedundancyBlocks != nil,
	}, nil
}

// SafeMode reports whether the namenode is in safe mode.
func (c *Client) SafeMode() (bool, error) {
	req := &hdfs.SetSafeModeRequestProto{
		Action: hdfs.SafeModeActionProto_SAFEMODE_GET.Enum(),
	}
	resp := &hdfs.SetSafeModeResponseProto{}

	err := c.namenode.Execute("setSafeMode", req, resp)
	if err != nil {
		return false, interpretException(err)
	}

	return resp.GetResult(), nil
}
