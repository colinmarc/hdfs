package main

import (
	"os"
)

func moveFromLocal(args []string, opts putOptions) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	// Do not remove the local sources when any copy failed, or data would be
	// lost.
	if err := put(args, opts); err != nil {
		return
	}

	for _, source := range args[:len(args)-1] {
		if source == "-" {
			continue
		}

		if err := os.RemoveAll(source); err != nil {
			fatal(err)
		}
	}
}

func moveToLocal(args []string) {
	fatal("moveToLocal: Option '-moveToLocal' is not implemented yet.")
}
