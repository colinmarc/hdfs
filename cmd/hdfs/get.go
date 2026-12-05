package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/colinmarc/hdfs/v2"
)

type getOptions struct {
	force     bool
	preserve  bool
	ignoreCrc bool
}

func get(args []string, opts getOptions) {
	if len(args) == 0 {
		fatalWithUsage()
	}

	var sources []string
	var dest string
	if len(args) == 1 {
		cwd, err := os.Getwd()
		if err != nil {
			fatal(err)
		}

		sources = args
		dest = cwd
	} else {
		sources = args[:len(args)-1]
		dest = args[len(args)-1]
	}

	normalized, nn, err := normalizePaths(sources)
	if err != nil {
		fatal(err)
	}

	client, err := getClient(nn)
	if err != nil {
		fatal(err)
	}

	expanded, err := expandPaths(client, normalized)
	if err != nil {
		fatal(err)
	}

	destInfo, destErr := os.Stat(dest)
	destIsDir := destErr == nil && destInfo.IsDir()
	if len(expanded) > 1 && !destIsDir {
		fatal(&os.PathError{"get", dest, errors.New("destination must be a directory")})
	}

	for _, source := range expanded {
		target := dest
		if destIsDir {
			target = filepath.Join(dest, path.Base(source))
		}

		// Preserved directory times must be applied after their children have
		// been written, so collect them and handle them at the end.
		var preservedDirs []string

		err = client.Walk(source, func(p string, fi os.FileInfo, err error) error {
			if err != nil {
				return err
			}

			relative := strings.TrimPrefix(p, source)
			relative = strings.TrimPrefix(relative, "/")
			fullDest := filepath.Join(target, relative)

			if fi.IsDir() {
				if info, err := os.Stat(fullDest); err == nil {
					if info.IsDir() {
						if opts.preserve {
							preservedDirs = append(preservedDirs, p)
						}
						return nil
					}

					return &os.PathError{"mkdir", fullDest, os.ErrExist}
				}

				mode := os.FileMode(0755)
				if opts.preserve {
					mode = localMode(fi.Mode())
				}

				if err := os.Mkdir(fullDest, mode); err != nil {
					return err
				}
				if err := os.Chmod(fullDest, mode); err != nil {
					return err
				}

				if opts.preserve {
					preservedDirs = append(preservedDirs, p)
				}
				return nil
			}

			return getFile(client, p, fullDest, fi, opts)
		})

		if err != nil {
			fatal(err)
		}

		if opts.preserve {
			// Children first: applying a directory's timestamps earlier would
			// be undone by creating files inside it.
			for i := len(preservedDirs) - 1; i >= 0; i-- {
				remote := preservedDirs[i]
				local := filepath.Join(target, strings.TrimPrefix(remote, source))
				if err := preserveLocalAttrs(client, remote, local); err != nil {
					fmt.Fprintln(os.Stderr, err)
					status = 1
				}
			}
		}
	}
}

func getFile(client *hdfs.Client, source, dest string, fi os.FileInfo, opts getOptions) error {
	if info, err := os.Stat(dest); err == nil {
		if info.IsDir() {
			return &os.PathError{"get", dest, errors.New("is a directory")}
		}
		if !opts.force {
			return &os.PathError{"get", dest, os.ErrExist}
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	reader, err := client.OpenWithOptions(source, hdfs.FileReaderOptions{
		SkipChecksum: opts.ignoreCrc,
	})
	if err != nil {
		return err
	}
	defer reader.Close()

	local, err := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
	if err != nil {
		return err
	}

	_, err = io.Copy(local, reader)
	closeErr := local.Close()
	if err != nil {
		os.Remove(dest)
		return err
	} else if closeErr != nil {
		os.Remove(dest)
		return closeErr
	}

	if opts.preserve {
		if err := preserveLocalAttrs(client, source, dest); err != nil {
			return err
		}
	}

	return nil
}

// preserveLocalAttrs copies HDFS permissions and timestamps onto a local
// file. Ownership is not copied because HDFS user/group names do not map
// reliably to local UIDs/GIDs; Hadoop itself only applies it on a best-effort
// basis.
func preserveLocalAttrs(client *hdfs.Client, source, dest string) error {
	info, err := client.Stat(source)
	if err != nil {
		return err
	}

	if err := os.Chmod(dest, localMode(info.Mode())); err != nil {
		return err
	}

	atime := info.ModTime()
	if hfi, ok := info.(*hdfs.FileInfo); ok && !hfi.AccessTime().IsZero() {
		atime = hfi.AccessTime()
	}

	return os.Chtimes(dest, atime, info.ModTime())
}

// localMode converts an HDFS mode (including setuid/setgid/sticky) to the
// os.FileMode bits understood by os.Chmod.
func localMode(mode os.FileMode) os.FileMode {
	result := mode.Perm()
	if mode&os.ModeSetuid != 0 {
		result |= os.ModeSetuid
	}
	if mode&os.ModeSetgid != 0 {
		result |= os.ModeSetgid
	}
	if mode&os.ModeSticky != 0 {
		result |= os.ModeSticky
	}

	return result
}
