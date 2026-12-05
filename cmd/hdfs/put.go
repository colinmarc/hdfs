package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/colinmarc/hdfs/v2"
)

type putOptions struct {
	force       bool
	preserve    bool
	directWrite bool // accepted for Hadoop compatibility; no temp file is used
	lazyPersist bool
	threads     int
	queueSize   int
}

// preservedRemoteDir records a remote directory whose modification time must
// be restored after its children have been created.
type preservedRemoteDir struct {
	remote string
	mtime  time.Time
}

func put(args []string, opts putOptions) error {
	if len(args) < 2 {
		fatalWithUsage()
	}

	dests, nn, err := normalizePaths(args[len(args)-1:])
	if err != nil {
		fatal(err)
	}

	dest := dests[0]
	client, err := getClient(nn)
	if err != nil {
		fatal(err)
	}

	destInfo, statErr := client.Stat(dest)
	destIsDir := statErr == nil && destInfo.IsDir()
	if len(args) > 2 && !destIsDir {
		fatal(&os.PathError{"put", dest, errors.New("destination must be a directory")})
	}

	var pool *copyPool
	if copyThreads(opts.threads) > 1 {
		pool = newCopyPool(opts.threads, opts.queueSize)
	}

	var preservedDirs []preservedRemoteDir
	var firstErr error

	for _, arg := range args[:len(args)-1] {
		if arg == "-" {
			putFromStdin(client, dest, opts)
			continue
		}

		source, err := filepath.Abs(arg)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			if firstErr == nil {
				firstErr = err
			}
			continue
		}

		if err := putFromFile(client, source, dest, opts, pool, &preservedDirs); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	if pool != nil {
		if err := reportCopyErrors(pool.wait()); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// Children first: creating files under a directory updates its mtime.
	for i := len(preservedDirs) - 1; i >= 0; i-- {
		dir := preservedDirs[i]
		if err := client.Chtimes(dir.remote, dir.mtime, dir.mtime); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	return firstErr
}

func putFromStdin(client *hdfs.Client, dest string, opts putOptions) {
	// If the destination exists, regardless of what it is, bail out unless
	// -f was given (in which case it is overwritten atomically below).
	_, err := client.Stat(dest)
	if err == nil && !opts.force {
		fatal(&os.PathError{"put", dest, os.ErrExist})
	} else if err != nil && !os.IsNotExist(err) {
		fatal(err)
	}

	mode := os.FileMode(0755)
	parentDir := path.Dir(dest)
	if parentDir != "." && parentDir != "/" {
		if err := client.MkdirAll(parentDir, mode); err != nil {
			fatal(err)
		}
	}

	writer, err := createForPut(client, dest, opts, 0)
	if err != nil {
		fatal(err)
	}

	if _, err := io.Copy(writer, os.Stdin); err != nil {
		writer.Close()
		fatal(err)
	}

	if err := closeWriter(writer); err != nil {
		fatal(err)
	}
}

func putFromFile(client *hdfs.Client, source, dest string, opts putOptions, pool *copyPool, preservedDirs *[]preservedRemoteDir) error {
	// If the destination is an existing directory, place it inside. Otherwise,
	// the destination is really the parent directory, and we need to rename the
	// source directory as we copy.
	existing, err := client.Stat(dest)
	if err == nil {
		if existing.IsDir() {
			dest = path.Join(dest, filepath.Base(source))
		} else if !opts.force {
			return &os.PathError{"mkdir", dest, os.ErrExist}
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	mode := os.FileMode(0755)
	err = filepath.Walk(source, func(p string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(source, p)
		if err != nil {
			return err
		}

		// rel uses the local filesystem's separator; HDFS paths always use
		// forward slashes.
		fullDest := path.Join(dest, filepath.ToSlash(rel))
		if fi.IsDir() {
			dirMode := mode
			if opts.preserve {
				dirMode = hdfsPermissions(fi.Mode())
			}

			if err := client.Mkdir(fullDest, dirMode); err != nil {
				return err
			}
			if opts.preserve {
				*preservedDirs = append(*preservedDirs, preservedRemoteDir{fullDest, fi.ModTime()})
			}
			return nil
		}

		task := func() error {
			return putOneFile(client, p, fullDest, fi, opts)
		}

		if pool == nil {
			return task()
		}

		pool.submit(task)
		return nil
	})

	return err
}

// putOneFile copies a single local file to HDFS, preserving its attributes
// when requested.
func putOneFile(client *hdfs.Client, source, dest string, fi os.FileInfo, opts putOptions) error {
	perm := os.FileMode(0)
	if opts.preserve {
		perm = hdfsPermissions(fi.Mode())
	}

	writer, err := createForPut(client, dest, opts, perm)
	if err != nil {
		return err
	}

	reader, err := os.Open(source)
	if err != nil {
		writer.Close()
		return err
	}

	_, err = io.Copy(writer, reader)
	closeErr := reader.Close()
	if err != nil {
		writer.Close()
		return err
	} else if closeErr != nil {
		writer.Close()
		return closeErr
	}

	if err := closeWriter(writer); err != nil {
		return err
	}

	if opts.preserve {
		if err := preserveRemoteTimes(client, dest, fi); err != nil {
			return err
		}
	}

	return nil
}

// createForPut opens dest for writing. With force, the namenode truncates an
// existing file in the same RPC (CREATE|OVERWRITE) rather than rejecting it,
// matching the Java client's `put -f` behavior.
func createForPut(client *hdfs.Client, dest string, opts putOptions, perm os.FileMode) (*hdfs.FileWriter, error) {
	return client.CreateWithOptions(dest, hdfs.CreateOptions{
		Overwrite:   opts.force,
		LazyPersist: opts.lazyPersist,
		Perm:        perm,
	})
}

// preserveRemoteTimes copies the local modification time onto a remote file.
// Ownership is not copied: HDFS user and group names do not map reliably from
// local UIDs/GIDs, and the namenode may reject the change for non-superusers.
func preserveRemoteTimes(client *hdfs.Client, dest string, fi os.FileInfo) error {
	// Use the same timestamp for atime and mtime, since os.FileInfo does not
	// expose a portable access time.
	return client.Chtimes(dest, fi.ModTime(), fi.ModTime())
}

// closeWriter retries Close while the namenode reports that the file is still
// being replicated. HDFS only releases the file lease once all blocks have
// been acknowledged, which can take a moment after the data itself is written.
func closeWriter(w *hdfs.FileWriter) error {
	var err error
	for i := 0; i < 300; i++ {
		err = w.Close()
		if !hdfs.IsErrReplicating(err) {
			return err
		}

		time.Sleep(100 * time.Millisecond)
	}

	return err
}
