package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"

	"github.com/colinmarc/hdfs/v2"
)

// cpDirAttrs is a directory whose attributes must be copied after all of its
// children have been created.
type cpDirAttrs struct {
	source string
	dest   string
}

func cp(args []string, force bool, preserve preserveAttrs, threads, queueSize int) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	sources, client, err := getClientAndExpandedPaths(args[:len(args)-1])
	if err != nil {
		fatal(err)
	}

	dests, _, err := normalizePaths(args[len(args)-1:])
	if err != nil {
		fatal(err)
	}

	dest := dests[0]
	destInfo, statErr := client.Stat(dest)
	destExists := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		fatal(statErr)
	}

	if len(sources) > 1 && (!destExists || !destInfo.IsDir()) {
		fatal(&os.PathError{"cp", dest, errors.New("destination must be a directory")})
	}

	var pool *copyPool
	if copyThreads(threads) > 1 {
		pool = newCopyPool(threads, queueSize)
	}

	var dirs []cpDirAttrs

	for _, source := range sources {
		target := dest
		if destExists && destInfo.IsDir() {
			target = path.Join(dest, path.Base(source))
		}

		if err := copyPath(client, source, target, force, preserve, pool, &dirs); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}

	if pool != nil {
		reportCopyErrors(pool.wait())
	}

	// Apply directory attributes after their children: creating children
	// changes the parent's modification time.
	for i := len(dirs) - 1; i >= 0; i-- {
		dir := dirs[i]
		if err := preserveFileAttributes(client, dir.source, dir.dest, preserve); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
		}
	}
}

func copyPath(client *hdfs.Client, source, dest string, force bool, preserve preserveAttrs, pool *copyPool, dirs *[]cpDirAttrs) error {
	if source == dest {
		return &os.PathError{"cp", source, errors.New("source and destination are the same")}
	}

	info, err := client.Stat(source)
	if err != nil {
		return err
	}

	if info.IsDir() {
		return copyDir(client, source, dest, force, preserve, pool, dirs)
	}

	task := func() error {
		return copyFile(client, source, dest, force, preserve)
	}

	if pool == nil {
		return task()
	}

	pool.submit(task)
	return nil
}

func copyFile(client *hdfs.Client, source, dest string, force bool, preserve preserveAttrs) error {
	sourceInfo, err := client.Stat(source)
	if err != nil {
		return err
	}

	if destInfo, err := client.Stat(dest); err == nil {
		if destInfo.IsDir() {
			return &os.PathError{"cp", dest, errors.New("is a directory")}
		} else if !force {
			return &os.PathError{"cp", dest, os.ErrExist}
		}

		if err := client.Remove(dest); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	perm := os.FileMode(0)
	if preserve.permissions || preserve.acl {
		perm = hdfsPermissions(sourceInfo.Mode())
	}

	writer, err := client.CreateWithOptions(dest, hdfs.CreateOptions{Perm: perm})
	if err != nil {
		return err
	}

	reader, err := client.Open(source)
	if err != nil {
		writer.Close()
		return err
	}
	defer reader.Close()

	if _, err := io.Copy(writer, reader); err != nil {
		writer.Close()
		return err
	}

	if err := closeWriter(writer); err != nil {
		return err
	}

	return preserveFileAttributes(client, source, dest, preserve)
}

func copyDir(client *hdfs.Client, source, dest string, force bool, preserve preserveAttrs, pool *copyPool, dirs *[]cpDirAttrs) error {
	if dest == source || strings.HasPrefix(dest, source+"/") {
		return &os.PathError{"cp", dest, errors.New("cannot copy a directory into itself")}
	}

	sourceInfo, err := client.Stat(source)
	if err != nil {
		return err
	}

	if destInfo, err := client.Stat(dest); err == nil {
		if !destInfo.IsDir() {
			return &os.PathError{"cp", dest, errors.New("not a directory")}
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	topMode := os.FileMode(0755)
	if preserve.permissions || preserve.acl {
		topMode = hdfsPermissions(sourceInfo.Mode())
	}

	err = client.MkdirAll(dest, topMode)
	if err != nil {
		return err
	}

	err = client.Walk(source, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		} else if p == source {
			return nil
		}

		relative := strings.TrimPrefix(p, source)
		relative = strings.TrimPrefix(relative, "/")
		target := path.Join(dest, relative)

		if info.IsDir() {
			mode := os.FileMode(0755)
			if preserve.permissions || preserve.acl {
				mode = hdfsPermissions(info.Mode())
			}
			if err := client.MkdirAll(target, mode); err != nil {
				return err
			}
			if preserve.any() {
				*dirs = append(*dirs, cpDirAttrs{p, target})
			}
			return nil
		}

		task := func() error {
			return copyFile(client, p, target, force, preserve)
		}

		if pool == nil {
			return task()
		}

		pool.submit(task)
		return nil
	})
	if err != nil {
		return err
	}

	if preserve.any() {
		*dirs = append(*dirs, cpDirAttrs{source, dest})
	}

	return nil
}

func preserveFileAttributes(client *hdfs.Client, source, dest string, preserve preserveAttrs) error {
	if !preserve.any() {
		return nil
	}

	info, err := client.Stat(source)
	if err != nil {
		return err
	}
	hfi, ok := info.(*hdfs.FileInfo)
	if !ok {
		return nil
	}

	if preserve.timestamps {
		atime := hfi.ModTime()
		if !hfi.AccessTime().IsZero() {
			atime = hfi.AccessTime()
		}
		if err := client.Chtimes(dest, atime, hfi.ModTime()); err != nil {
			return err
		}
	}

	if preserve.ownership {
		destInfo, err := client.Stat(dest)
		if err != nil {
			return err
		}
		dhfi := destInfo.(*hdfs.FileInfo)
		if dhfi.Owner() != hfi.Owner() || dhfi.OwnerGroup() != hfi.OwnerGroup() {
			if err := client.Chown(dest, hfi.Owner(), hfi.OwnerGroup()); err != nil {
				return err
			}
		}
	}

	if preserve.acl {
		status, err := client.GetAclStatus(source)
		if err != nil {
			return err
		}
		if len(status.Entries) > 0 {
			if err := client.SetAcl(dest, status.Entries); err != nil {
				return err
			}
		}
	}

	if preserve.xattr {
		attrs, err := client.ListXAttrs(source)
		if err != nil {
			return err
		}
		for key, value := range attrs {
			// The raw.* namespace is only writable under /.reserved/raw.
			if strings.HasPrefix(key, "raw.") {
				continue
			}
			if err := client.SetXAttr(dest, key, value); err != nil {
				return err
			}
		}
	}

	return nil
}
