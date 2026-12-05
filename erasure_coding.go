package hdfs

import (
	"fmt"
	"sort"
	"strings"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// systemErasureCodingPolicies holds the built-in policies from Hadoop's
// SystemErasureCodingPolicies. The namenode sends only the ID and state for
// these, and every client resolves the name and schema locally.
var systemErasureCodingPolicies = map[uint32]ErasureCodingPolicy{
	1: {Name: "RS-6-3-1024k", CodecName: "rs", DataUnits: 6, ParityUnits: 3, CellSize: 1048576},
	2: {Name: "RS-3-2-1024k", CodecName: "rs", DataUnits: 3, ParityUnits: 2, CellSize: 1048576},
	3: {Name: "RS-LEGACY-6-3-1024k", CodecName: "rs-legacy", DataUnits: 6, ParityUnits: 3, CellSize: 1048576},
	4: {Name: "XOR-2-1-1024k", CodecName: "xor", DataUnits: 2, ParityUnits: 1, CellSize: 1048576},
	5: {Name: "RS-10-4-1024k", CodecName: "rs", DataUnits: 10, ParityUnits: 4, CellSize: 1048576},
}

// ErasureCodingPolicy describes an HDFS erasure coding policy. It mirrors the
// information returned by `hdfs ec -listPolicies` and `hdfs ec -getPolicy`.
type ErasureCodingPolicy struct {
	ID          uint32
	Name        string
	CodecName   string
	DataUnits   int
	ParityUnits int
	CellSize    int
	State       string
	Options     map[string]string
}

// String formats the policy the way Hadoop's ErasureCodingPolicyInfo does.
func (p ErasureCodingPolicy) String() string {
	keys := make([]string, 0, len(p.Options))
	for key := range p.Options {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var options strings.Builder
	for _, key := range keys {
		options.WriteString(", ")
		options.WriteString(key)
		options.WriteString("=")
		options.WriteString(p.Options[key])
	}

	return fmt.Sprintf(
		"ErasureCodingPolicy=[Name=%s, Schema=[ECSchema=[Codec=%s, numDataUnits=%d, numParityUnits=%d%s]], CellSize=%d, Id=%d], State=%s",
		p.Name, p.CodecName, p.DataUnits, p.ParityUnits, options.String(), p.CellSize, p.ID, p.State)
}

// ErasureCodingCodec is a codec supported by the cluster, along with the list
// of coder implementations in fallback order.
type ErasureCodingCodec struct {
	Codec  string
	Coders string
}

// GetErasureCodingPolicies returns all erasure coding policies known to the
// namenode, including disabled and removed policies.
func (c *Client) GetErasureCodingPolicies() ([]ErasureCodingPolicy, error) {
	req := &hdfs.GetErasureCodingPoliciesRequestProto{}
	resp := &hdfs.GetErasureCodingPoliciesResponseProto{}

	err := c.namenode.Execute("getErasureCodingPolicies", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	policies := make([]ErasureCodingPolicy, 0, len(resp.GetEcPolicies()))
	for _, policy := range resp.GetEcPolicies() {
		policies = append(policies, erasureCodingPolicyFromProto(policy))
	}

	return policies, nil
}

// GetErasureCodingPolicy returns the erasure coding policy applied to the
// named path. It returns nil (and no error) when the path uses replication.
func (c *Client) GetErasureCodingPolicy(name string) (*ErasureCodingPolicy, error) {
	req := &hdfs.GetErasureCodingPolicyRequestProto{Src: proto.String(name)}
	resp := &hdfs.GetErasureCodingPolicyResponseProto{}

	err := c.namenode.Execute("getErasureCodingPolicy", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	policy := resp.GetEcPolicy()
	if policy == nil {
		return nil, nil
	}

	result := erasureCodingPolicyFromProto(policy)
	return &result, nil
}

// GetErasureCodingCodecs returns the erasure coding codecs supported by the
// cluster.
func (c *Client) GetErasureCodingCodecs() ([]ErasureCodingCodec, error) {
	req := &hdfs.GetErasureCodingCodecsRequestProto{}
	resp := &hdfs.GetErasureCodingCodecsResponseProto{}

	err := c.namenode.Execute("getErasureCodingCodecs", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	codecs := make([]ErasureCodingCodec, 0, len(resp.GetCodec()))
	for _, codec := range resp.GetCodec() {
		codecs = append(codecs, ErasureCodingCodec{
			Codec:  codec.GetCodec(),
			Coders: codec.GetCoders(),
		})
	}

	return codecs, nil
}

func erasureCodingPolicyFromProto(policy *hdfs.ErasureCodingPolicyProto) ErasureCodingPolicy {
	// Built-in policies are transmitted as ID and state only; the client is
	// expected to fill in the rest from its own table.
	if policy.GetName() == "" {
		if builtin, ok := systemErasureCodingPolicies[policy.GetId()]; ok {
			builtin.ID = policy.GetId()
			builtin.State = policy.GetState().String()
			return builtin
		}
	}

	result := ErasureCodingPolicy{
		ID:       policy.GetId(),
		Name:     policy.GetName(),
		CellSize: int(policy.GetCellSize()),
		State:    policy.GetState().String(),
	}

	if schema := policy.GetSchema(); schema != nil {
		result.CodecName = schema.GetCodecName()
		result.DataUnits = int(schema.GetDataUnits())
		result.ParityUnits = int(schema.GetParityUnits())

		if len(schema.GetOptions()) > 0 {
			result.Options = make(map[string]string, len(schema.GetOptions()))
			for _, option := range schema.GetOptions() {
				result.Options[option.GetKey()] = option.GetValue()
			}
		}
	}

	return result
}
