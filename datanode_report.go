package hdfs

import (
	"fmt"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
)

// DatanodeReportType selects the datanodes returned by GetDatanodeReport.
type DatanodeReportType int

const (
	DatanodeReportAll DatanodeReportType = iota
	DatanodeReportLive
	DatanodeReportDead
	DatanodeReportDecommissioning
	DatanodeReportEnteringMaintenance
	DatanodeReportInMaintenance
)

func (t DatanodeReportType) toProto() hdfs.DatanodeReportTypeProto {
	switch t {
	case DatanodeReportLive:
		return hdfs.DatanodeReportTypeProto_LIVE
	case DatanodeReportDead:
		return hdfs.DatanodeReportTypeProto_DEAD
	case DatanodeReportDecommissioning:
		return hdfs.DatanodeReportTypeProto_DECOMMISSIONING
	case DatanodeReportEnteringMaintenance:
		return hdfs.DatanodeReportTypeProto_ENTERING_MAINTENANCE
	case DatanodeReportInMaintenance:
		return hdfs.DatanodeReportTypeProto_IN_MAINTENANCE
	default:
		return hdfs.DatanodeReportTypeProto_ALL
	}
}

// DatanodeInfo describes a datanode as reported by the namenode. The fields
// mirror the information printed by `hdfs dfsadmin -report`.
type DatanodeInfo struct {
	UUID            string
	IPAddress       string
	HostName        string
	XferPort        uint32
	InfoPort        uint32
	IpcPort         uint32
	Capacity        uint64
	DfsUsed         uint64
	Remaining       uint64
	BlockPoolUsed   uint64
	NonDfsUsed      uint64
	CacheCapacity   uint64
	CacheUsed       uint64
	XceiverCount    uint32
	NumBlocks       uint32
	Location        string
	UpgradeDomain   string
	AdminState      string
	LastUpdate      time.Time
	LastBlockReport time.Time
	HasLastUpdate   bool
	HasBlockReport  bool
}

// Address returns the datanode's data transfer address, in host:port form.
func (d DatanodeInfo) Address() string {
	return fmt.Sprintf("%s:%d", d.IPAddress, d.XferPort)
}

// DecommissionStatus returns the human readable decommission state used by
// dfsadmin -report.
func (d DatanodeInfo) DecommissionStatus() string {
	switch d.AdminState {
	case "DECOMMISSIONED":
		return "Decommissioned"
	case "DECOMMISSION_INPROGRESS":
		return "Decommission in progress"
	case "IN_MAINTENANCE":
		return "In maintenance"
	case "ENTERING_MAINTENANCE":
		return "Entering maintenance"
	default:
		return "Normal"
	}
}

// DfsUsedPercent returns the fraction of the datanode's capacity in use. It
// mirrors HDFS, which reports 100% when the capacity is unknown.
func (d DatanodeInfo) DfsUsedPercent() float64 {
	if d.Capacity == 0 {
		return 1
	}

	return float64(d.DfsUsed) / float64(d.Capacity)
}

// RemainingPercent returns the fraction of the datanode's capacity remaining.
func (d DatanodeInfo) RemainingPercent() float64 {
	if d.Capacity == 0 {
		return 0
	}

	return float64(d.Remaining) / float64(d.Capacity)
}

// CacheUsedPercent returns the fraction of the datanode's cache in use. It
// mirrors HDFS, which reports 100% when the capacity is unknown.
func (d DatanodeInfo) CacheUsedPercent() float64 {
	if d.CacheCapacity == 0 {
		return 1
	}

	return float64(d.CacheUsed) / float64(d.CacheCapacity)
}

// CacheRemainingPercent returns the fraction of the datanode's cache
// remaining.
func (d DatanodeInfo) CacheRemainingPercent() float64 {
	if d.CacheCapacity == 0 {
		return 0
	}

	return float64(d.CacheCapacity-d.CacheUsed) / float64(d.CacheCapacity)
}

// GetDatanodeReport returns the datanodes of the requested type.
func (c *Client) GetDatanodeReport(reportType DatanodeReportType) ([]DatanodeInfo, error) {
	req := &hdfs.GetDatanodeReportRequestProto{Type: reportType.toProto().Enum()}
	resp := &hdfs.GetDatanodeReportResponseProto{}

	err := c.namenode.Execute("getDatanodeReport", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	nodes := make([]DatanodeInfo, 0, len(resp.GetDi()))
	for _, node := range resp.GetDi() {
		info := DatanodeInfo{
			Capacity:      node.GetCapacity(),
			DfsUsed:       node.GetDfsUsed(),
			Remaining:     node.GetRemaining(),
			BlockPoolUsed: node.GetBlockPoolUsed(),
			NonDfsUsed:    node.GetNonDfsUsed(),
			CacheCapacity: node.GetCacheCapacity(),
			CacheUsed:     node.GetCacheUsed(),
			XceiverCount:  node.GetXceiverCount(),
			NumBlocks:     node.GetNumBlocks(),
			Location:      node.GetLocation(),
			UpgradeDomain: node.GetUpgradeDomain(),
			AdminState:    node.GetAdminState().String(),
		}

		if id := node.GetId(); id != nil {
			info.UUID = id.GetDatanodeUuid()
			info.IPAddress = id.GetIpAddr()
			info.HostName = id.GetHostName()
			info.XferPort = id.GetXferPort()
			info.InfoPort = id.GetInfoPort()
			info.IpcPort = id.GetIpcPort()
		}

		if updated := node.GetLastUpdate(); updated != 0 {
			info.LastUpdate = time.UnixMilli(int64(updated))
			info.HasLastUpdate = true
		}
		if lastReport := node.GetLastBlockReportTime(); lastReport != 0 {
			info.LastBlockReport = time.UnixMilli(int64(lastReport))
			info.HasBlockReport = true
		}

		nodes = append(nodes, info)
	}

	return nodes, nil
}
