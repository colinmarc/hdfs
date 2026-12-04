package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

func chmod(args []string, recursive bool) {
	if len(args) < 2 {
		fatalWithUsage()
	}

	modeSpec := args[0]
	octal, isOctal, err := parseOctalMode(modeSpec)
	if err != nil {
		fatal(err)
	}

	var clauses []chmodClause
	if !isOctal {
		clauses, err = parseSymbolicMode(modeSpec)
		if err != nil {
			fatal(err)
		}
	}

	expanded, client, err := getClientAndExpandedPaths(args[1:])
	if err != nil {
		fatal(err)
	}

	apply := func(p string, fi os.FileInfo) error {
		mode := octal
		if !isOctal {
			mode = applySymbolicMode(uint32(hdfsPermissions(fi.Mode())), clauses, fi.IsDir())
		}

		return client.Chmod(p, os.FileMode(mode))
	}

	visit := func(p string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		if err := apply(p, fi); err != nil {
			fmt.Fprintln(os.Stderr, err)
			status = 1
			return err
		}
		return nil
	}

	for _, p := range expanded {
		if recursive {
			err = client.Walk(p, visit)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				status = 1
			}
		} else {
			info, err := client.Stat(p)
			if err != nil {
				fatal(err)
			}

			_ = visit(p, info, nil)
		}
	}
}

func parseOctalMode(spec string) (uint32, bool, error) {
	if spec == "" {
		return 0, false, fmt.Errorf("chmod: empty mode")
	}

	for _, c := range spec {
		if c < '0' || c > '7' {
			return 0, false, nil
		}
	}

	mode, err := strconv.ParseUint(spec, 8, 32)
	if err != nil {
		return 0, false, fmt.Errorf("chmod: invalid mode %q", spec)
	}

	return uint32(mode), true, nil
}

type chmodClause struct {
	who   string
	op    byte
	perms string
}

func parseSymbolicMode(spec string) ([]chmodClause, error) {
	var clauses []chmodClause
	for _, part := range strings.Split(spec, ",") {
		if part == "" {
			return nil, fmt.Errorf("chmod: invalid mode %q", spec)
		}

		i := 0
		for i < len(part) && strings.ContainsRune("ugoa", rune(part[i])) {
			i++
		}
		who := part[:i]

		if i >= len(part) || (part[i] != '+' && part[i] != '-' && part[i] != '=') {
			return nil, fmt.Errorf("chmod: invalid mode %q", spec)
		}
		op := part[i]
		i++

		perms := part[i:]
		for _, c := range perms {
			if !strings.ContainsRune("rwxXst", c) {
				return nil, fmt.Errorf("chmod: invalid mode %q", spec)
			}
		}

		clauses = append(clauses, chmodClause{who: who, op: op, perms: perms})
	}

	return clauses, nil
}

func applySymbolicMode(mode uint32, clauses []chmodClause, isDir bool) uint32 {
	for _, clause := range clauses {
		who := clause.who
		if who == "" {
			who = "a"
		}

		classes := who
		if strings.ContainsRune(classes, 'a') {
			classes = "ugo"
		}

		var classMask uint32
		for _, c := range classes {
			switch c {
			case 'u':
				classMask |= 0700
			case 'g':
				classMask |= 0070
			case 'o':
				classMask |= 0007
			}
		}

		var bits uint32
		for _, c := range clause.perms {
			switch c {
			case 'r':
				bits |= classMask & 0444
			case 'w':
				bits |= classMask & 0222
			case 'x':
				bits |= classMask & 0111
			case 'X':
				if isDir || mode&0111 != 0 {
					bits |= classMask & 0111
				}
			case 's':
				if strings.ContainsRune(classes, 'u') {
					bits |= 04000
				}
				if strings.ContainsRune(classes, 'g') {
					bits |= 02000
				}
			case 't':
				bits |= 01000
			}
		}

		switch clause.op {
		case '+':
			mode |= bits
		case '-':
			mode &^= bits
		case '=':
			mode &^= classMask
			if strings.ContainsRune(classes, 'u') {
				mode &^= 04000
			}
			if strings.ContainsRune(classes, 'g') {
				mode &^= 02000
			}
			if strings.ContainsRune(classes, 'o') {
				mode &^= 01000
			}
			mode |= bits
		}
	}

	return mode & 07777
}
