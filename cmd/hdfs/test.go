package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/colinmarc/hdfs/v2"
)

func test(args []string, exists, file, dir, empty, nonempty, read, write bool) {
	if len(args) == 0 {
		fatalWithUsage()
	}

	numFlags := 0
	for _, b := range []bool{exists, dir, file, nonempty, empty, read, write} {
		if b {
			numFlags++
		}
	}

	if numFlags != 1 {
		fatal("exactly one test flag must be specified")
	}

	expanded, client, err := getClientAndExpandedPaths(args)
	if err != nil {
		fatal(err)
	}

	for _, p := range expanded {
		if read || write {
			mode := hdfs.AccessRead
			if write {
				mode = hdfs.AccessWrite
			}
			if err := client.CheckAccess(p, mode); err != nil {
				// Missing paths and permission denials both mean the test
				// condition is false.
				status = 1
			}
			continue
		}

		fi, err := client.Stat(p)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		ok := false
		if fi == nil {
			ok = false
		} else {
			switch {
			case exists:
				ok = true
			case dir:
				ok = fi.IsDir()
			case file:
				ok = !fi.IsDir()
			case nonempty:
				ok = fi.Size() != 0
			case empty:
				ok = fi.Size() == 0
			}
		}

		if !ok {
			status = 1
		}
	}
}
