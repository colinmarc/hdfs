package main

import (
	"fmt"
	"strings"
)

// stripBoolFlag removes Java-style long options (which use a single dash, as
// in `hadoop fs -skipTrash`) from args and reports whether any was present.
// It never touches args[0], which is the command name.
func stripBoolFlag(args []string, names ...string) ([]string, bool) {
	if len(args) == 0 {
		return args, false
	}

	out := make([]string, 0, len(args))
	out = append(out, args[0])
	found := false

	for _, arg := range args[1:] {
		matched := false
		for _, name := range names {
			if arg == name {
				matched = true
				break
			}
		}

		if matched {
			found = true
		} else {
			out = append(out, arg)
		}
	}

	return out, found
}

// stripIgnoreCrc accepts -ignoreCrc in the casing variants used by different
// Hadoop releases.
func stripIgnoreCrc(args []string) ([]string, bool) {
	return stripBoolFlag(args, "-ignoreCrc", "-ignorecrc", "--ignoreCrc", "--ignorecrc")
}

// preserveAttrs is the set of file attributes selected by cp's -p[topax].
type preserveAttrs struct {
	timestamps  bool
	ownership   bool
	permissions bool
	acl         bool
	xattr       bool
}

func (p preserveAttrs) any() bool {
	return p.timestamps || p.ownership || p.permissions || p.acl || p.xattr
}

func defaultPreserveAttrs() preserveAttrs {
	return preserveAttrs{
		timestamps:  true,
		ownership:   true,
		permissions: true,
	}
}

// parseCpArgs removes cp's -p[topax] option from args and returns the
// remaining options and positional arguments for getopt. Hadoop allows the
// attribute letters directly attached to -p, which getopt cannot express.
func parseCpArgs(args []string) ([]string, preserveAttrs, error) {
	out := make([]string, 0, len(args))
	preserve := preserveAttrs{}
	sawPreserve := false
	stopOptions := false

	for _, arg := range args {
		if stopOptions {
			out = append(out, arg)
			continue
		}
		if arg == "--" {
			stopOptions = true
			out = append(out, arg)
			continue
		}

		if strings.HasPrefix(arg, "-p") && !strings.HasPrefix(arg, "--") {
			sawPreserve = true
			suffix := arg[2:]
			if suffix == "" {
				preserve = defaultPreserveAttrs()
				continue
			}

			for _, c := range suffix {
				switch c {
				case 't':
					preserve.timestamps = true
				case 'o':
					preserve.ownership = true
				case 'p':
					preserve.permissions = true
				case 'a':
					preserve.acl = true
					preserve.permissions = true
				case 'x':
					preserve.xattr = true
				default:
					return nil, preserve, fmt.Errorf("cp: invalid -p attribute %q", string(c))
				}
			}

			continue
		}

		// Handle combined short options such as -fp or -pf.
		if len(arg) > 2 && arg[0] == '-' && arg[1] != '-' &&
			isShortOptionCluster(arg[1:]) && strings.ContainsRune(arg[1:], 'p') {
			var rest strings.Builder
			for _, c := range arg[1:] {
				if c == 'p' {
					sawPreserve = true
					preserve = defaultPreserveAttrs()
				} else {
					rest.WriteRune(c)
				}
			}

			if rest.Len() > 0 {
				out = append(out, "-"+rest.String())
			}
			continue
		}

		out = append(out, arg)
	}

	if sawPreserve && !preserve.any() {
		preserve = defaultPreserveAttrs()
	}

	return out, preserve, nil
}

func isShortOptionCluster(s string) bool {
	for _, c := range s {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			return false
		}
	}

	return s != ""
}

// parseGetmergeArgs parses getmerge's Java-style options. -nl is a single
// option in Hadoop, so it cannot be left to getopt without being split into
// -n -l.
func parseGetmergeArgs(args []string) ([]string, bool, bool, error) {
	paths := make([]string, 0, len(args))
	addNewlines := false
	skipEmpty := false

	for _, arg := range args {
		switch arg {
		case "-nl", "-n":
			addNewlines = true
		case "-skip-empty-file", "--skip-empty-file":
			skipEmpty = true
		default:
			if strings.HasPrefix(arg, "-") && arg != "-" {
				return nil, false, false, fmt.Errorf("getmerge: unknown option %s", arg)
			}
			paths = append(paths, arg)
		}
	}

	return paths, addNewlines, skipEmpty, nil
}
