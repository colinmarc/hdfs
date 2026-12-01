package main

import (
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/colinmarc/hdfs/v2"
)

// lsTimeMode controls which timestamp is used for sorting and display, similar
// to the unix ls flags:
//
//	lsTimeName:     no flag (sort by name, like unix ls)
//	lsTimeModified: -t (sort by modification time; also the fallback for -c)
//	lsTimeAccess:   -u (sort by access time)
//	lsTimeChanged:  -c (sort by inode change time; HDFS doesn't expose ctime
//	                 over the protocol, so this falls back to modification time)
type lsTimeMode int

const (
	lsTimeName lsTimeMode = iota
	lsTimeModified
	lsTimeAccess
	lsTimeChanged
)

func ls(paths []string, long, all, humanReadable, recursive bool, timeMode lsTimeMode, noSort bool) {
	paths, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	if len(paths) == 0 {
		paths = []string{userDir(client)}
	}

	files := make([]string, 0, len(paths))
	fileInfos := make([]os.FileInfo, 0, len(paths))

	var dirs []string
	for _, p := range paths {
		fi, err := client.Stat(p)
		if err != nil {
			fatal(err)
		}

		if fi.IsDir() {
			dirs = append(dirs, p)
		} else {
			files = append(files, p)
			fileInfos = append(fileInfos, fi)
		}
	}

	// The target is a directory; print its contents instead of the directory
	// entry itself. Even recursive ls on a single directory still just prints the
	// toplevel first, without a leading "/foo/bar:".
	skipTopLevel := false
	if len(files) == 0 && len(dirs) == 1 {
		printDir(client, dirs[0], long, all, humanReadable, timeMode, noSort)
		skipTopLevel = true
	}

	if long {
		tw := lsTabWriter()
		for _, entry := range sortEntries(timeMode, noSort, makeEntries(files, fileInfos)...) {
			printLong(tw, entry.name, entry.info, humanReadable, timeMode)
		}

		tw.Flush()
	} else {
		for _, entry := range sortEntries(timeMode, noSort, makeEntries(files, fileInfos)...) {
			fmt.Println(entry.name)
		}
	}

	// Add all nested directories for the recursive case. These are printed as
	// "siblings".
	if recursive {
		var nestedDirs []string
		for _, dir := range dirs {
			client.Walk(dir, func(path string, info os.FileInfo, err error) error {
				if err != nil {
					return err
				}

				if info.IsDir() {
					nestedDirs = append(nestedDirs, path)
				}

				return nil
			})
		}

		dirs = nestedDirs
	}

	if skipTopLevel && len(dirs) > 0 {
		dirs = dirs[1:]
	}

	for i, dir := range dirs {
		if i > 0 || len(files) > 0 || skipTopLevel {
			fmt.Println()
		}

		fmt.Printf("%s:\n", dir)
		printDir(client, dir, long, all, humanReadable, timeMode, noSort)
	}
}

type lsEntry struct {
	name string
	info os.FileInfo
}

func makeEntries(names []string, infos []os.FileInfo) []lsEntry {
	entries := make([]lsEntry, 0, len(names))
	for i, name := range names {
		entries = append(entries, lsEntry{name: name, info: infos[i]})
	}

	return entries
}

// sortEntries orders entries newest-first for the given time mode, like unix
// ls -t. Entries with identical timestamps are sorted by name ascending.
// When noSort is set (ls -U), the directory order is preserved.
func sortEntries(timeMode lsTimeMode, noSort bool, entries ...lsEntry) []lsEntry {
	if noSort || len(entries) < 2 {
		return entries
	}

	// HDFS doesn't expose the inode change time (ctime) over the protocol, so
	// -c falls back to sorting by modification time. For access time (-u), the
	// namenode may have access time tracking disabled, in which case all the
	// timestamps will be zero; fall back to modification time as well.
	accessTimeUnavailable := false
	if timeMode == lsTimeAccess {
		accessTimeUnavailable = true
		for _, entry := range entries {
			if at, ok := accessTime(entry); ok && !at.IsZero() {
				accessTimeUnavailable = false
				break
			}
		}
	}

	sort.SliceStable(entries, func(i, j int) bool {
		if timeMode == lsTimeName {
			return entries[i].name < entries[j].name
		}

		// Newest first, like unix ls -t.
		ti, tj := entryTime(entries[i], timeMode), entryTime(entries[j], timeMode)
		if accessTimeUnavailable || timeMode == lsTimeChanged {
			ti, tj = entries[i].info.ModTime(), entries[j].info.ModTime()
		}

		if !ti.Equal(tj) {
			return ti.After(tj)
		}

		return entries[i].name < entries[j].name
	})

	return entries
}

func accessTime(entry lsEntry) (time.Time, bool) {
	if fi, ok := entry.info.(interface{ AccessTime() time.Time }); ok {
		return fi.AccessTime(), true
	}

	return time.Time{}, false
}

func entryTime(entry lsEntry, timeMode lsTimeMode) time.Time {
	if timeMode == lsTimeAccess {
		if at, ok := accessTime(entry); ok {
			return at
		}
	}

	return entry.info.ModTime()
}

func printDir(client *hdfs.Client, dir string, long, all, humanReadable bool, timeMode lsTimeMode, noSort bool) {
	dirReader, err := client.Open(dir)
	if err != nil {
		fatal(err)
	}

	var entries []lsEntry
	for partial := []os.FileInfo(nil); ; {
		partial, err = dirReader.Readdir(100)
		for _, file := range partial {
			if !all && strings.HasPrefix(file.Name(), ".") {
				continue
			}

			entries = append(entries, lsEntry{name: file.Name(), info: file})
		}

		if err == io.EOF {
			break
		} else if err != nil {
			fatal(err)
		}
	}

	if all {
		dirInfo, err := client.Stat(dir)
		if err != nil {
			fatal(err)
		}

		parentPath := path.Join(dir, "..")
		parentInfo, err := client.Stat(parentPath)
		if err != nil {
			fatal(err)
		}

		entries = append(entries,
			lsEntry{name: ".", info: dirInfo},
			lsEntry{name: "..", info: parentInfo})
	}

	entries = sortEntries(timeMode, noSort, entries...)

	var tw *tabwriter.Writer
	if long {
		tw = lsTabWriter()
		defer tw.Flush()
	}

	for _, entry := range entries {
		if long {
			printLong(tw, entry.name, entry.info, humanReadable, timeMode)
		} else {
			fmt.Println(entry.name)
		}
	}
}

func printLong(tw *tabwriter.Writer, name string, info os.FileInfo, humanReadable bool, timeMode lsTimeMode) {
	fi := info.(*hdfs.FileInfo)
	// mode owner group size date(\w tab) time/year name
	mode := fi.Mode().String()
	owner := fi.Owner()
	group := fi.OwnerGroup()
	size := strconv.FormatInt(fi.Size(), 10)
	if humanReadable {
		size = formatBytes(uint64(fi.Size()))
	}

	modtime := entryTime(lsEntry{name: name, info: fi}, timeMode)
	date := modtime.Format("Jan _2")
	var timeOrYear string
	if modtime.Year() == time.Now().Year() {
		timeOrYear = modtime.Format("15:04")
	} else {
		timeOrYear = modtime.Format("2006")
	}

	fmt.Fprintf(tw, "%s \t%s \t %s \t %s \t%s \t%s \t%s\n",
		mode, owner, group, size, date, timeOrYear, name)
}

func lsTabWriter() *tabwriter.Writer {
	return tabwriter.NewWriter(os.Stdout, 3, 8, 0, ' ', tabwriter.AlignRight|tabwriter.TabIndent)
}
