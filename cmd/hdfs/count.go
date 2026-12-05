package main

import (
	"fmt"
	"os"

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
}

func count(paths []string, opts countOptions) {
	if len(paths) == 0 {
		fatalWithUsage()
	}

	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	// Hadoop ignores -x when -q or -u is given.
	excludeSnapshots := opts.excludeSnapshots && !opts.showQuota && !opts.showUsage

	if opts.verbose {
		printCountHeader(opts)
	}

	for _, p := range expanded {
		summary, err := client.GetContentSummary(p)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		nameQuota, remainingNameQuota := quotaValues(summary)
		spaceQuota, remainingSpaceQuota := spaceQuotaValues(summary)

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

		directoryCount := summary.DirectoryCount()
		fileCount := summary.FileCount()
		contentSize := summary.Size()
		if excludeSnapshots {
			directoryCount -= summary.SnapshotDirectoryCount()
			fileCount -= summary.SnapshotFileCount()
			contentSize -= summary.SnapshotLength()
		}

		contentSizeText := formatCountNumber(contentSize, opts.humanReadable)
		ecPolicy := summary.ErasureCodingPolicy()

		var snapshotText string
		if opts.showSnapshots {
			snapshotText = formatCountSnapshots(summary, opts.humanReadable)
		}

		switch {
		case opts.showUsage:
			fmt.Printf("%12s %15s %15s %15s ",
				nameQuota, remainingNameQuota, spaceQuota, remainingSpaceQuota)
			if opts.showECPolicy {
				fmt.Printf("%s ", ecPolicy)
			}
			if opts.showSnapshots {
				fmt.Print(snapshotText)
			}
			fmt.Printf("%s\n", p)
		case opts.showQuota:
			fmt.Printf("%12s %15s %15s %15s %12d %12d %18s ",
				nameQuota, remainingNameQuota, spaceQuota, remainingSpaceQuota,
				directoryCount, fileCount, contentSizeText)
			if opts.showECPolicy {
				fmt.Printf("%s ", ecPolicy)
			}
			if opts.showSnapshots {
				fmt.Print(snapshotText)
			}
			fmt.Printf("%s\n", p)
		default:
			fmt.Printf("%12d %12d %18s ", directoryCount, fileCount, contentSizeText)
			if opts.showECPolicy {
				fmt.Printf("%s ", ecPolicy)
			}
			if opts.showSnapshots {
				fmt.Print(snapshotText)
			}
			fmt.Printf("%s\n", p)
		}
	}
}

func printCountHeader(opts countOptions) {
	if opts.showUsage {
		fmt.Printf("%12s %15s %15s %15s ", "QUOTA", "REM_QUOTA", "SPACE_QUOTA", "REM_SPACE_QUOTA")
		if opts.showECPolicy {
			fmt.Printf("%s ", "ERASURECODING_POLICY")
		}
		if opts.showSnapshots {
			fmt.Print(countSnapshotHeader())
		}
		fmt.Println("PATHNAME")
		return
	}

	if opts.showQuota {
		fmt.Printf("%12s %15s %15s %15s %12s %12s %18s ",
			"QUOTA", "REM_QUOTA", "SPACE_QUOTA", "REM_SPACE_QUOTA",
			"DIR_COUNT", "FILE_COUNT", "CONTENT_SIZE")
	} else {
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
	if size < 1024 {
		return fmt.Sprintf("%d", size)
	}

	units := []string{"K", "M", "G", "T", "P"}
	value := float64(size)
	for _, unit := range units {
		value /= 1024
		if value < 1024 || unit == "P" {
			return fmt.Sprintf("%.1f %s", value, unit)
		}
	}

	return fmt.Sprintf("%d", size)
}

func parseCountSize(value string) int64 {
	var size int64
	fmt.Sscanf(value, "%d", &size)
	return size
}
