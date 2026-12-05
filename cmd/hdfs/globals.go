package main

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/colinmarc/hdfs/v2/hadoopconf"
)

var (
	// confOverrides holds values passed with Hadoop's -D option.
	confOverrides = make(hadoopconf.HadoopConf)
	// confFile is the extra XML resource passed with -conf, if any.
	confFile string
)

// extractGlobalOptions removes Hadoop's generic options (-D, -fs, -conf)
// from args and records them. They may appear before or after the command,
// matching the way GenericOptionsParser is commonly used.
func extractGlobalOptions(args []string) ([]string, error) {
	out := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "-D":
			if i+1 >= len(args) {
				return nil, errors.New("-D requires a key=value argument")
			}
			i++
			if err := setConfOverride(args[i]); err != nil {
				return nil, err
			}
		case strings.HasPrefix(arg, "-D") && len(arg) > 2:
			if err := setConfOverride(arg[2:]); err != nil {
				return nil, err
			}
		case arg == "-fs" || arg == "--fs":
			if i+1 >= len(args) {
				return nil, errors.New("-fs requires a filesystem URI")
			}
			i++
			confOverrides["fs.defaultFS"] = args[i]
		case strings.HasPrefix(arg, "-fs="):
			confOverrides["fs.defaultFS"] = arg[len("-fs="):]
		case arg == "-conf" || arg == "--conf":
			if i+1 >= len(args) {
				return nil, errors.New("-conf requires a file argument")
			}
			i++
			confFile = args[i]
		case strings.HasPrefix(arg, "-conf="):
			confFile = arg[len("-conf="):]
		case arg == "-tokenCacheFile":
			// Hadoop accepts this option; the client already honors
			// HADOOP_TOKEN_FILE_LOCATION. Accept and ignore the value so
			// scripts don't fail, but do not override the environment.
			if i+1 >= len(args) {
				return nil, errors.New("-tokenCacheFile requires a file argument")
			}
			i++
		default:
			out = append(out, arg)
		}
	}

	return out, nil
}

func setConfOverride(property string) error {
	key, value, ok := strings.Cut(property, "=")
	if !ok || key == "" {
		return fmt.Errorf("invalid -D option %q: expected key=value", property)
	}

	confOverrides[key] = value
	return nil
}

// loadHadoopConf loads the environment configuration, overlays the -conf
// resource (when given), and finally applies -D overrides.
func loadHadoopConf() (hadoopconf.HadoopConf, error) {
	conf, err := hadoopconf.LoadFromEnvironment()
	if err != nil {
		return nil, err
	}

	if confFile != "" {
		fileConf, err := hadoopconf.LoadFile(confFile)
		if err != nil {
			return nil, err
		} else if fileConf == nil {
			return nil, fmt.Errorf("%s: configuration file not found", confFile)
		}

		if conf == nil {
			conf = make(hadoopconf.HadoopConf)
		}
		for key, value := range fileConf {
			conf[key] = value
		}
	}

	if conf == nil && len(confOverrides) > 0 {
		conf = make(hadoopconf.HadoopConf)
	}
	for key, value := range confOverrides {
		conf[key] = value
	}

	return conf, nil
}

// globalOptionsKey returns a stable string used to isolate cached clients
// that were built with different -D/-conf/-fs settings.
func globalOptionsKey() string {
	keys := make([]string, 0, len(confOverrides))
	for key := range confOverrides {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteString(confFile)
	for _, key := range keys {
		b.WriteString("\x00")
		b.WriteString(key)
		b.WriteString("=")
		b.WriteString(confOverrides[key])
	}

	return b.String()
}
