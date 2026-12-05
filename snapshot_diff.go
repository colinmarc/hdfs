package hdfs

import (
	"strings"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// SnapshotDiffEntry is one difference between two snapshots.
type SnapshotDiffEntry struct {
	// Type is the modification label: "+" (create), "M" (modify), "-"
	// (delete), or "R" (rename).
	Type string
	// SourcePath is the path relative to the snapshot root. It is empty for
	// the root directory itself.
	SourcePath string
	// TargetPath is set for renames; it is the rename destination, relative
	// to the snapshot root.
	TargetPath string
}

// String formats the entry the way Hadoop does: the modification label, a
// tab, the relative source path, and (for renames) an arrow and the target.
func (e SnapshotDiffEntry) String() string {
	result := e.Type + "\t" + formatDiffPath(e.SourcePath)
	if e.Type == "R" {
		result += " -> " + formatDiffPath(e.TargetPath)
	}

	return result
}

func formatDiffPath(relative string) string {
	if relative == "" {
		return "."
	}

	return "./" + relative
}

// SnapshotDiffReport is the result of comparing two snapshots, or a snapshot
// and the current tree.
type SnapshotDiffReport struct {
	SnapshotRoot string
	FromSnapshot string
	ToSnapshot   string
	Entries      []SnapshotDiffEntry
}

// String formats the report the way Hadoop's SnapshotDiffReport does.
func (r *SnapshotDiffReport) String() string {
	from := "current directory"
	if r.FromSnapshot != "" {
		from = "snapshot " + r.FromSnapshot
	}

	to := "current directory"
	if r.ToSnapshot != "" {
		to = "snapshot " + r.ToSnapshot
	}

	var b strings.Builder
	b.WriteString("Difference between ")
	b.WriteString(from)
	b.WriteString(" and ")
	b.WriteString(to)
	b.WriteString(" under directory ")
	b.WriteString(r.SnapshotRoot)
	b.WriteString(":\n")

	for _, entry := range r.Entries {
		b.WriteString(entry.String())
		b.WriteString("\n")
	}

	return b.String()
}

// SnapshotDiff returns the difference between two snapshots of the named
// directory. Either name may be empty to compare against the current tree.
func (c *Client) SnapshotDiff(dir, from, to string) (*SnapshotDiffReport, error) {
	req := &hdfs.GetSnapshotDiffReportRequestProto{
		SnapshotRoot: proto.String(dir),
		FromSnapshot: proto.String(from),
		ToSnapshot:   proto.String(to),
	}
	resp := &hdfs.GetSnapshotDiffReportResponseProto{}

	err := c.namenode.Execute("getSnapshotDiffReport", req, resp)
	if err != nil {
		return nil, interpretException(err)
	}

	report := resp.GetDiffReport()
	result := &SnapshotDiffReport{
		SnapshotRoot: report.GetSnapshotRoot(),
		FromSnapshot: report.GetFromSnapshot(),
		ToSnapshot:   report.GetToSnapshot(),
	}

	for _, entry := range report.GetDiffReportEntries() {
		result.Entries = append(result.Entries, SnapshotDiffEntry{
			Type:       entry.GetModificationLabel(),
			SourcePath: string(entry.GetFullpath()),
			TargetPath: string(entry.GetTargetPath()),
		})
	}

	return result, nil
}
