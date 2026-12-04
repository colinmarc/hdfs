package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/colinmarc/hdfs/v2"
)

func truncate(args []string, wait bool) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	size, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		fatal(err)
	}
	if size < 0 {
		fatal("truncate: length must not be negative")
	}

	expanded, client, err := getClientAndExpandedPaths(args[1:])
	if err != nil {
		fatal(err)
	}

	for _, p := range expanded {
		done, err := client.Truncate(p, size)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		if wait && !done {
			waitForTruncate(client, p, size)
		}
	}
}

func waitForTruncate(client *hdfs.Client, name string, size int64) {
	for {
		info, err := client.Stat(name)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			return
		}

		if info.Size() == size {
			return
		}

		time.Sleep(time.Second)
	}
}
