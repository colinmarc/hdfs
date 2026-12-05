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
	"unicode"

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

type lsOptions struct {
	long             bool
	all              bool
	humanReadable    bool
	recursive        bool
	timeMode         lsTimeMode
	noSort           bool
	pathOnly         bool
	dirsAsFiles      bool
	hideNonPrintable bool
	sortSize         bool
	reverse          bool
	showECPolicy     bool
}

func ls(paths []string, opts lsOptions) {
	paths, client, err := getClientAndExpandedPaths(paths)
	if err != nil {
		fatal(err)
	}

	if len(paths) == 0 {
		paths = []string{userDir(client)}
	}

	// -e needs the long format; otherwise there is no column to put the
	// policy in.
	if opts.showECPolicy && !opts.pathOnly {
		opts.long = true
	}

	recursive := opts.recursive && !opts.dirsAsFiles

	files := make([]string, 0, len(paths))
	fileInfos := make([]os.FileInfo, 0, len(paths))

	var dirs []string
	for _, p := range paths {
		fi, err := client.Stat(p)
		if err != nil {
			fatal(err)
		}

		if fi.IsDir() && !opts.dirsAsFiles {
			dirs = append(dirs, p)
		} else {
			files = append(files, p)
			fileInfos = append(fileInfos, fi)
		}
	}

	if opts.pathOnly {
		lsPaths(client, dirs, files, recursive, opts)
		return
	}

	// The target is a directory; print its contents instead of the directory
	// entry itself. Even recursive ls on a single directory still just prints the
	// toplevel first, without a leading "/foo/bar:".
	skipTopLevel := false
	if len(files) == 0 && len(dirs) == 1 {
		printDir(client, dirs[0], opts)
		skipTopLevel = true
	}

	if opts.long {
		tw := lsTabWriter()
		for _, entry := range sortEntries(opts, makeEntries(files, fileInfos)...) {
			printLong(tw, entry.name, entry.info, opts)
		}

		tw.Flush()
	} else {
		for _, entry := range sortEntries(opts, makeEntries(files, fileInfos)...) {
			fmt.Println(displayName(entry.name, opts))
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

		fmt.Printf("%s:\n", displayName(dir, opts))
		printDir(client, dir, opts)
	}
}

// lsPaths implements -C: print fully qualified paths, without the long
// format or directory headers.
func lsPaths(client *hdfs.Client, dirs, files []string, recursive bool, opts lsOptions) {
	for _, p := range files {
		fmt.Println(displayName(p, opts))
	}

	for _, dir := range dirs {
		if recursive {
			client.Walk(dir, func(p string, info os.FileInfo, err error) error {
				if err != nil {
					fmt.Fprintln(os.Stderr, err)
					status = 1
					return nil
				}

				// Hadoop prints the children of a command-line directory,
				// not the directory argument itself.
				if p == dir {
					return nil
				}

				fmt.Println(displayName(p, opts))
				return nil
			})
			continue
		}

		entries, err := readDirEntries(client, dir, false)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			continue
		}

		for _, entry := range entries {
			fmt.Println(displayName(path.Join(dir, entry.name), opts))
		}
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

// sortEntries orders entries like the Hadoop ls command. Time sorting is
// newest-first, size sorting is largest-first, and name sorting is ascending.
// When noSort is set (ls -U), the directory order is preserved.
func sortEntries(opts lsOptions, entries ...lsEntry) []lsEntry {
	if opts.noSort || len(entries) < 2 {
		return entries
	}

	// HDFS doesn't expose the inode change time (ctime) over the protocol, so
	// -c falls back to sorting by modification time. For access time (-u), the
	// namenode may have access time tracking disabled, in which case all the
	// timestamps will be zero; fall back to modification time as well.
	accessTimeUnavailable := false
	if opts.timeMode == lsTimeAccess {
		accessTimeUnavailable = true
		for _, entry := range entries {
			if at, ok := accessTime(entry); ok && !at.IsZero() {
				accessTimeUnavailable = false
				break
			}
		}
	}

	sort.SliceStable(entries, func(i, j int) bool {
		cmp := compareEntries(entries[i], entries[j], opts, accessTimeUnavailable)
		if opts.reverse {
			return cmp > 0
		}

		return cmp < 0
	})

	return entries
}

// compareEntries returns -1 when a sorts before b, 1 when it sorts after, and
// 0 when they are equivalent.
func compareEntries(a, b lsEntry, opts lsOptions, accessTimeUnavailable bool) int {
	if opts.timeMode != lsTimeName {
		ta, tb := entryTime(a, opts.timeMode), entryTime(b, opts.timeMode)
		if accessTimeUnavailable || opts.timeMode == lsTimeChanged {
			ta, tb = a.info.ModTime(), b.info.ModTime()
		}

		if !ta.Equal(tb) {
			if ta.After(tb) {
				return -1
			}
			return 1
		}
	} else if opts.sortSize {
		sa, sb := a.info.Size(), b.info.Size()
		if sa != sb {
			if sa > sb {
				return -1
			}
			return 1
		}
	}

	switch {
	case a.name < b.name:
		return -1
	case a.name > b.name:
		return 1
	default:
		return 0
	}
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

func readDirEntries(client *hdfs.Client, dir string, all bool) ([]lsEntry, error) {
	dirReader, err := client.Open(dir)
	if err != nil {
		return nil, err
	}
	defer dirReader.Close()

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
			return nil, err
		}
	}

	if all {
		dirInfo, err := client.Stat(dir)
		if err != nil {
			return nil, err
		}

		parentPath := path.Join(dir, "..")
		parentInfo, err := client.Stat(parentPath)
		if err != nil {
			return nil, err
		}

		entries = append(entries,
			lsEntry{name: ".", info: dirInfo},
			lsEntry{name: "..", info: parentInfo})
	}

	return entries, nil
}

func printDir(client *hdfs.Client, dir string, opts lsOptions) {
	entries, err := readDirEntries(client, dir, opts.all)
	if err != nil {
		fatal(err)
	}

	entries = sortEntries(opts, entries...)

	var tw *tabwriter.Writer
	if opts.long {
		tw = lsTabWriter()
		defer tw.Flush()
	}

	for _, entry := range entries {
		if opts.long {
			printLong(tw, entry.name, entry.info, opts)
		} else {
			fmt.Println(displayName(entry.name, opts))
		}
	}
}

func printLong(tw *tabwriter.Writer, name string, info os.FileInfo, opts lsOptions) {
	fi := info.(*hdfs.FileInfo)
	mode := fi.Mode().String()
	if fi.HasAcl() {
		mode += "+"
	} else {
		mode += " "
	}

	// Hadoop prints the replication factor for files and "-" for directories.
	replication := "-"
	if !fi.IsDir() {
		replication = strconv.Itoa(fi.Replication())
	}

	owner := fi.Owner()
	group := fi.OwnerGroup()
	size := strconv.FormatInt(fi.Size(), 10)
	if opts.humanReadable {
		size = formatBytes(uint64(fi.Size()))
	}

	modtime := entryTime(lsEntry{name: name, info: fi}, opts.timeMode)
	date := modtime.Format("2006-01-02 15:04")

	// The tab writer is configured with zero padding, so each cell carries a
	// trailing space. Without it, an empty group column (or the size column
	// running into the date) would concatenate fields.
	if opts.showECPolicy {
		fmt.Fprintf(tw, "%s \t%s \t%s \t%s \t%s \t%s \t%s \t%s\n",
			mode, replication, owner, group, fi.ErasureCodingPolicy(), size, date,
			displayName(name, opts))
	} else {
		fmt.Fprintf(tw, "%s \t%s \t%s \t%s \t%s \t%s \t%s\n",
			mode, replication, owner, group, size, date, displayName(name, opts))
	}
}

func displayName(name string, opts lsOptions) string {
	if !opts.hideNonPrintable {
		return name
	}

	return printableString(name)
}

// printableString replaces non-printable characters with '?', like Hadoop's
// ls -q option.
func printableString(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsPrint(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('?')
		}
	}

	return b.String()
}

func lsTabWriter() *tabwriter.Writer {
	return tabwriter.NewWriter(os.Stdout, 3, 8, 0, ' ', tabwriter.AlignRight|tabwriter.TabIndent)
}
