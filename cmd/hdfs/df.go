package main

import (
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/colinmarc/hdfs/v2"
)

func df(paths []string, humanReadable bool) {
	if len(paths) == 0 {
		paths = []string{"/"}
	}

	normalized, namenode, err := normalizePaths(paths)
	if err != nil {
		fatal(err)
	}

	client, err := getClient(namenode)
	if err != nil {
		fatal(err)
	}

	tw := tabwriter.NewWriter(os.Stdout, 3, 8, 0, ' ', tabwriter.AlignRight)
	fmt.Fprintf(tw, "Filesystem \tSize \tUsed \tAvailable \t Use%% \tMounted on\n")

	filesystem := filesystemName(client)
	for _, p := range normalized {
		fs, err := client.StatFs()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		usePercent := 0
		if fs.Capacity > 0 {
			usePercent = int(100 * fs.Used / fs.Capacity)
		}

		if humanReadable {
			fmt.Fprintf(tw, "%s \t%s \t%s \t%s \t%d%% \t%s\n",
				filesystem,
				formatBytes(fs.Capacity),
				formatBytes(fs.Used),
				formatBytes(fs.Remaining),
				usePercent,
				p)
		} else {
			fmt.Fprintf(tw, "%s \t%d \t%d \t%d \t%d%% \t%s\n",
				filesystem, fs.Capacity, fs.Used, fs.Remaining, usePercent, p)
		}
	}

	tw.Flush()
}

// filesystemName returns the filesystem URI Hadoop's df would display.
func filesystemName(client *hdfs.Client) string {
	if namenodes := client.Namenodes(); len(namenodes) > 0 {
		return "hdfs://" + namenodes[0]
	}

	if namenode := os.Getenv("HADOOP_NAMENODE"); namenode != "" {
		return "hdfs://" + namenode
	}

	return "hdfs://"
}
