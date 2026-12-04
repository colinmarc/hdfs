package main

import (
	"fmt"
	"os"
)

func concat(args []string) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	paths, namenode, err := normalizePaths(args)
	if err != nil {
		fatal(err)
	}

	target := paths[0]
	if hasGlob(target) {
		fatal("concat: the target must be a single file")
	}

	client, err := getClient(namenode)
	if err != nil {
		fatal(err)
	}

	sources, err := expandPaths(client, paths[1:])
	if err != nil {
		fatal(err)
	}

	if err := client.Concat(target, sources); err != nil {
		fmt.Fprintln(os.Stderr, err)
		status = 1
	}
}
