package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/colinmarc/hdfs/v2"
)

type countOptions struct {
	showQuota        bool
	humanReadable    bool
	verbose          bool
	showUsage        bool
	showECPolicy     bool
	excludeSnapshots bool
	showSnapshots    bool
	storageTypes     string
	showTypeQuota    bool
}

func count(paths []string, opts countOptions) {
	if len(paths) == 0 {
		fatalWithUsage()
	}

	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	// Hadoop ignores -x when -q or -u is given, and says so.
	if opts.excludeSnapshots && (opts.showQuota || opts.showUsage) {
		fmt.Println("q or u option is given, the -x option is ignored.")
	}
	excludeSnapshots := opts.excludeSnapshots && !opts.showQuota && !opts.showUsage

	showTypeQuota := opts.showTypeQuota && (opts.showQuota || opts.showUsage)
	var storageTypes []string
	if showTypeQuota {
		storageTypes, err = parseStorageTypes(opts.storageTypes)
		if err != nil {
			fatal(err)
		}
	}

	if opts.verbose {
		printCountHeader(opts, showTypeQuota, storageTypes)
	}

	for _, p := range expanded {
		var typeQuotaText string
		if showTypeQuota {
			usage, err := client.GetQuotaUsage(p)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				status = 1
				continue
			}

			typeQuotaText = formatTypeQuota(usage, storageTypes, opts.humanReadable)
		}

		// The type quota columns do not need a content summary; Hadoop only
		// fetches one for -e and -s in that mode.
		var summary *hdfs.ContentSummary
		if !showTypeQuota || opts.showECPolicy || opts.showSnapshots {
			var err error
			summary, err = client.GetContentSummary(p)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				status = 1
				continue
			}
		}

		var nameQuota, remainingNameQuota, spaceQuota, remainingSpaceQuota string
		var directoryCount, fileCount int
		var contentSizeText, ecPolicy, snapshotText string

		if summary != nil {
			nameQuota, remainingNameQuota = quotaValues(summary)
			spaceQuota, remainingSpaceQuota = spaceQuotaValues(summary)

			if opts.humanReadable {
				if nameQuota != "none" {
					nameQuota = formatCountSize(parseCountSize(nameQuota))
				}
				if remainingNameQuota != "inf" {
					remainingNameQuota = formatCountSize(parseCountSize(remainingNameQuota))
				}
				if spaceQuota != "none" {
					spaceQuota = formatCountSize(parseCountSize(spaceQuota))
				}
				if remainingSpaceQuota != "inf" {
					remainingSpaceQuota = formatCountSize(parseCountSize(remainingSpaceQuota))
				}
			}

			directoryCount = summary.DirectoryCount()
			fileCount = summary.FileCount()
			contentSize := summary.Size()
			if excludeSnapshots {
				directoryCount -= summary.SnapshotDirectoryCount()
				fileCount -= summary.SnapshotFileCount()
				contentSize -= summary.SnapshotLength()
			}

			contentSizeText = formatCountNumber(contentSize, opts.humanReadable)
			ecPolicy = summary.ErasureCodingPolicy()

			if opts.showSnapshots {
				snapshotText = formatCountSnapshots(summary, opts.humanReadable)
			}
		}

		switch {
		case showTypeQuota:
			fmt.Print(typeQuotaText)
		case opts.showUsage:
			fmt.Printf("%12s %15s %15s %15s ",
				nameQuota, remainingNameQuota, spaceQuota, remainingSpaceQuota)
		case opts.showQuota:
			fmt.Printf("%12s %15s %15s %15s %12d %12d %18s ",
				nameQuota, remainingNameQuota, spaceQuota, remainingSpaceQuota,
				directoryCount, fileCount, contentSizeText)
		default:
			fmt.Printf("%12d %12d %18s ", directoryCount, fileCount, contentSizeText)
		}

		if opts.showECPolicy {
			fmt.Printf("%s ", ecPolicy)
		}
		if opts.showSnapshots {
			fmt.Print(snapshotText)
		}
		fmt.Printf("%s\n", p)
	}
}

// parseStorageTypes validates the comma-separated list accepted by count -t.
func parseStorageTypes(value string) ([]string, error) {
	if value == "" || strings.EqualFold(value, "all") {
		return []string{"SSD", "DISK", "ARCHIVE"}, nil
	}

	var types []string
	for _, part := range strings.Split(value, ",") {
		name := strings.ToUpper(strings.TrimSpace(part))
		switch name {
		case "RAM_DISK", "SSD", "DISK", "ARCHIVE", "PROVIDED", "NVDIMM":
			types = append(types, name)
		default:
			return nil, fmt.Errorf("invalid storage type %q", part)
		}
	}

	return types, nil
}

// formatTypeQuota renders the per-storage-type quota columns.
func formatTypeQuota(usage *hdfs.QuotaUsage, types []string, humanReadable bool) string {
	var b strings.Builder

	for _, storageType := range types {
		quota, consumed := usage.TypeQuota(storageType)
		quotaText := "none"
		remainingText := "inf"

		if quota >= 0 {
			if humanReadable {
				quotaText = formatCountSize(quota)
				remainingText = formatCountSize(quota - consumed)
			} else {
				quotaText = fmt.Sprintf("%d", quota)
				remainingText = fmt.Sprintf("%d", quota-consumed)
			}
		}

		fmt.Fprintf(&b, "%13s %17s ", quotaText, remainingText)
	}

	return b.String()
}

func printCountHeader(opts countOptions, showTypeQuota bool, storageTypes []string) {
	switch {
	case showTypeQuota:
		for _, storageType := range storageTypes {
			fmt.Printf("%13s %17s ", storageType+"_QUOTA", "REM_"+storageType+"_QUOTA")
		}
	case opts.showUsage:
		fmt.Printf("%12s %15s %15s %15s ", "QUOTA", "REM_QUOTA", "SPACE_QUOTA", "REM_SPACE_QUOTA")
	case opts.showQuota:
		fmt.Printf("%12s %15s %15s %15s %12s %12s %18s ",
			"QUOTA", "REM_QUOTA", "SPACE_QUOTA", "REM_SPACE_QUOTA",
			"DIR_COUNT", "FILE_COUNT", "CONTENT_SIZE")
	default:
		fmt.Printf("%12s %12s %18s ", "DIR_COUNT", "FILE_COUNT", "CONTENT_SIZE")
	}

	if opts.showECPolicy {
		fmt.Printf("%s ", "ERASURECODING_POLICY")
	}
	if opts.showSnapshots {
		fmt.Print(countSnapshotHeader())
	}
	fmt.Println("PATHNAME")
}

func countSnapshotHeader() string {
	return fmt.Sprintf("%18s %24s %24s %28s ",
		"SNAPSHOT_LENGTH", "SNAPSHOT_FILE_COUNT", "SNAPSHOT_DIR_COUNT", "SNAPSHOT_SPACE_CONSUMED")
}

func formatCountSnapshots(summary *hdfs.ContentSummary, humanReadable bool) string {
	length := formatCountNumber(summary.SnapshotLength(), humanReadable)
	fileCount := formatCountNumber(int64(summary.SnapshotFileCount()), humanReadable)
	dirCount := formatCountNumber(int64(summary.SnapshotDirectoryCount()), humanReadable)
	space := formatCountNumber(summary.SnapshotSpaceConsumed(), humanReadable)

	return fmt.Sprintf("%18s %24s %24s %28s ", length, fileCount, dirCount, space)
}

func quotaValues(summary *hdfs.ContentSummary) (string, string) {
	quota := summary.NameQuota()
	if quota < 0 {
		return "none", "inf"
	}

	remaining := quota - (summary.DirectoryCount() + summary.FileCount())
	return fmt.Sprintf("%d", quota), fmt.Sprintf("%d", remaining)
}

func spaceQuotaValues(summary *hdfs.ContentSummary) (string, string) {
	quota := summary.SpaceQuota()
	if quota < 0 {
		return "none", "inf"
	}

	remaining := quota - summary.SizeAfterReplication()
	return fmt.Sprintf("%d", quota), fmt.Sprintf("%d", remaining)
}

func formatCountNumber(value int64, humanReadable bool) string {
	if humanReadable {
		return formatCountSize(value)
	}

	return fmt.Sprintf("%d", value)
}

func formatCountSize(size int64) string {
	return formatBinarySize(size, 1)
}

func parseCountSize(value string) int64 {
	var size int64
	fmt.Sscanf(value, "%d", &size)
	return size
}
