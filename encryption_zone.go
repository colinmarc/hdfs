package hdfs

import (
	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// EncryptionZone describes an HDFS encryption zone. It is the read-only subset
// of the information exposed by `hdfs crypto -listZones`.
type EncryptionZone struct {
	ID      int64
	Path    string
	KeyName string
	Suite   string
	Version string
}

// ListEncryptionZones returns all encryption zones in the cluster, using the
// namenode's batched listing API.
//
// This requires superuser privileges.
func (c *Client) ListEncryptionZones() ([]EncryptionZone, error) {
	var zones []EncryptionZone
	var prevID int64

	for {
		req := &hdfs.ListEncryptionZonesRequestProto{Id: proto.Int64(prevID)}
		resp := &hdfs.ListEncryptionZonesResponseProto{}

		err := c.namenode.Execute("listEncryptionZones", req, resp)
		if err != nil {
			return nil, interpretException(err)
		}

		for _, zone := range resp.GetZones() {
			zones = append(zones, EncryptionZone{
				ID:      zone.GetId(),
				Path:    zone.GetPath(),
				KeyName: zone.GetKeyName(),
				Suite:   zone.GetSuite().String(),
				Version: zone.GetCryptoProtocolVersion().String(),
			})
			prevID = zone.GetId()
		}

		if !resp.GetHasMore() {
			return zones, nil
		}
	}
}
