package hdfs

import (
	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
)

// HAServiceState is the state of a namenode: ACTIVE, STANDBY, OBSERVER, or
// INITIALIZING.
type HAServiceState string

const (
	HAServiceStateInitializing HAServiceState = "INITIALIZING"
	HAServiceStateActive       HAServiceState = "ACTIVE"
	HAServiceStateStandby      HAServiceState = "STANDBY"
	HAServiceStateObserver     HAServiceState = "OBSERVER"
)

// HAServiceState returns the HA state of the namenode the client is currently
// connected to. It is the read-only subset of `hdfs haadmin
// -getServiceState`.
func (c *Client) HAServiceState() (HAServiceState, error) {
	req := &hdfs.HAServiceStateRequestProto{}
	resp := &hdfs.HAServiceStateResponseProto{}

	err := c.namenode.Execute("getHAServiceState", req, resp)
	if err != nil {
		return "", interpretException(err)
	}

	return HAServiceState(resp.GetState().String()), nil
}
