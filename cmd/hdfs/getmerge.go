package main

import (
	"io"
	"os"
	"path"

	"github.com/colinmarc/hdfs/v2"
)

func getmerge(args []string, addNewlines, skipEmpty bool) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	dest := args[len(args)-1]
	sources, nn, err := normalizePaths(args[:len(args)-1])
	if err != nil {
		fatal(err)
	}

	client, err := getClient(nn)
	if err != nil {
		fatal(err)
	}

	sources, err = expandPaths(client, sources)
	if err != nil {
		fatal(err)
	}

	// Collect all the files before creating the destination, so a bad source
	// does not leave an empty output file behind. Like Hadoop, only descend
	// one level into a source directory and skip its subdirectories.
	var files []string
	for _, source := range sources {
		info, err := client.Stat(source)
		if err != nil {
			fatal(err)
		}

		if !info.IsDir() {
			files = append(files, source)
			continue
		}

		children, err := client.ReadDir(source)
		if err != nil {
			fatal(err)
		}

		for _, child := range children {
			if !child.IsDir() {
				files = append(files, path.Join(source, child.Name()))
			}
		}
	}

	local, err := os.Create(dest)
	if err != nil {
		fatal(err)
	}
	defer local.Close()

	for _, file := range files {
		if err := mergeFile(client, local, file, addNewlines, skipEmpty); err != nil {
			fatal(err)
		}
	}
}

func mergeFile(client *hdfs.Client, out io.Writer, name string, addNewlines, skipEmpty bool) error {
	reader, err := client.Open(name)
	if err != nil {
		return err
	}
	defer reader.Close()

	size := reader.Stat().Size()
	if size > 0 {
		if _, err := io.Copy(out, reader); err != nil {
			return err
		}
	}

	if addNewlines && (size > 0 || !skipEmpty) {
		if _, err := io.WriteString(out, "\n"); err != nil {
			return err
		}
	}

	return nil
}
