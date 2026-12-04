package main

import (
	"encoding/hex"
	"fmt"

	"github.com/colinmarc/hdfs/v2"
)

func checksum(paths []string, verbose bool) {
	expanded, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	for _, p := range expanded {
		reader, err := client.Open(p)
		if err != nil {
			fatal(err)
		}

		info, err := reader.ChecksumInfo()
		if err != nil {
			reader.Close()
			fatal(err)
		}

		// Hadoop prints <path>\t<algorithm>\t<hex>, and with -v it appends
		// the file's block size.
		if verbose {
			fi := reader.Stat().(*hdfs.FileInfo)
			fmt.Printf("%s\t%s\t%s\tBlockSize=%d\n", p, info.Algorithm,
				hex.EncodeToString(info.Bytes), fi.BlockSize())
		} else {
			fmt.Printf("%s\t%s\t%s\n", p, info.Algorithm, hex.EncodeToString(info.Bytes))
		}

		if err := reader.Close(); err != nil {
			fatal(err)
		}
	}
}
