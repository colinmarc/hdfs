package main

import (
	"fmt"
	"os"
	"path"
	"text/tabwriter"

	"github.com/colinmarc/hdfs/v2"
)

func du(args []string, summarize, humanReadable, verbose, excludeSnapshots bool) {
	if len(args) == 0 {
		args = []string{"."}
	}

	expanded, client, err := getClientAndExpandedPaths(args)
	if err != nil {
		fatal(err)
	}

	tw := tabwriter.NewWriter(os.Stdout, 8, 8, 0, ' ', 0)
	defer tw.Flush()

	if verbose {
		fmt.Fprintln(tw, "SIZE \tDISK_SPACE_CONSUMED_WITH_ALL_REPLICAS \tFULL_PATH_NAME")
	}

	for _, p := range expanded {
		info, err := client.Stat(p)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		// Hadoop's du only expands one level of a directory unless -s is
		// given. Each row is the child's full recursive size.
		if !summarize && info.IsDir() {
			children, err := client.ReadDir(p)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				status = 1
				continue
			}

			for _, child := range children {
				printDUSummary(tw, client, path.Join(p, child.Name()), humanReadable, excludeSnapshots)
			}

			continue
		}

		printDUSummary(tw, client, p, humanReadable, excludeSnapshots)
	}
}

func printDUSummary(tw *tabwriter.Writer, client *hdfs.Client, p string, humanReadable, excludeSnapshots bool) {
	summary, err := client.GetContentSummary(p)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		status = 1
		return
	}

	length := summary.Size()
	spaceConsumed := summary.SizeAfterReplication()
	if excludeSnapshots {
		length -= summary.SnapshotLength()
		spaceConsumed -= summary.SnapshotSpaceConsumed()
	}

	fmt.Fprintf(tw, "%s \t%s \t%s\n",
		formatDUSize(length, humanReadable),
		formatDUSize(spaceConsumed, humanReadable),
		p)
}

func formatDUSize(size int64, humanReadable bool) string {
	if humanReadable {
		return formatBytes(uint64(size))
	}

	return fmt.Sprintf("%d", size)
}
