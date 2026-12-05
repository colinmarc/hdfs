package main

import (
	"fmt"
	"os"
	"time"
)

type touchOptions struct {
	noCreate   bool
	accessOnly bool
	modOnly    bool
	timestamp  string
}

func touch(paths []string, opts touchOptions) {
	if len(paths) == 0 {
		fatalWithUsage()
	}

	var timestamp time.Time
	if opts.timestamp != "" {
		var err error
		timestamp, err = time.ParseInLocation("20060102:150405", opts.timestamp, time.Local)
		if err != nil {
			fatal("invalid timestamp (expected yyyyMMdd:HHmmss):", opts.timestamp)
		}
	}

	paths, nn, err := normalizePaths(paths)
	if err != nil {
		fatal(err)
	}

	client, err := getClient(nn)
	if err != nil {
		fatal(err)
	}

	for _, p := range paths {
		if hasGlob(p) {
			fatal(&os.PathError{"touch", p, os.ErrNotExist})
		}

		info, err := client.Stat(p)
		if err == nil {
			if info.IsDir() {
				fatal(&os.PathError{"touch", p, fmt.Errorf("is a directory")})
			}

			atime, mtime := touchTimes(opts, timestamp)
			if err := client.ChtimesPartial(p, atime, mtime); err != nil {
				fatal(err)
			}
			continue
		} else if !os.IsNotExist(err) {
			fatal(err)
		}

		if opts.noCreate {
			continue
		}

		if err := client.CreateEmptyFile(p); err != nil {
			fatal(err)
		}

		// If a timestamp or an explicit -a/-m was given, apply it now. With
		// neither flag, creation already set both times to now.
		atime, mtime := touchTimes(opts, timestamp)
		if atime != nil || mtime != nil {
			if err := client.ChtimesPartial(p, atime, mtime); err != nil {
				fatal(err)
			}
		}
	}
}

// touchTimes returns the timestamps to set. A nil pointer means "leave this
// timestamp unchanged".
func touchTimes(opts touchOptions, timestamp time.Time) (*time.Time, *time.Time) {
	changeAccess := opts.accessOnly || !opts.modOnly
	changeMod := opts.modOnly || !opts.accessOnly

	value := timestamp
	if value.IsZero() {
		value = time.Now()
	}

	var atime, mtime *time.Time
	if changeAccess {
		v := value
		atime = &v
	}
	if changeMod {
		v := value
		mtime = &v
	}

	return atime, mtime
}
