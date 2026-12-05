package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/colinmarc/hdfs/v2/hadoopconf"
)

const (
	trashDirName     = ".Trash"
	trashCurrentName = "Current"
	// checkpointFormat is the format Hadoop uses for trash checkpoints.
	checkpointFormat = "060102150405"
	// legacyCheckpointFormat is the format used before Hadoop 0.23.
	legacyCheckpointFormat = "0601021504"
	// defaultSafelyDeleteLimit matches hadoop.shell.safely.delete.limit.num.files.
	defaultSafelyDeleteLimit = 100
)

// trashPolicy implements the subset of Hadoop's TrashPolicyDefault needed by
// the `rm` and `expunge` commands. Trash roots inside encryption zones are not
// special-cased, because the client does not support encryption zones.
type trashPolicy struct {
	client   *hdfs.Client
	interval time.Duration
	root     string
	current  string
}

// newTrashPolicy builds a trash policy from the loaded configuration. When
// useServer is set, a non-zero fs.trash.interval reported by the namenode
// wins over the local configuration, matching Trash.moveToAppropriateTrash.
func newTrashPolicy(client *hdfs.Client, conf hadoopconf.HadoopConf, useServer bool) (*trashPolicy, error) {
	var minutes float64

	if value := conf["fs.trash.interval"]; value != "" {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid fs.trash.interval %q: %s", value, err)
		}
		minutes = parsed
	}

	if useServer {
		defaults, err := client.ServerDefaults()
		if err != nil {
			return nil, fmt.Errorf("Failed to get server trash configuration: %s", err)
		}
		if defaults.TrashInterval != 0 {
			minutes = float64(defaults.TrashInterval)
		}
	}

	if minutes < 0 {
		minutes = 0
	}

	root := path.Join(userDir(client), trashDirName)
	return &trashPolicy{
		client:   client,
		interval: time.Duration(minutes * float64(time.Minute)),
		root:     root,
		current:  path.Join(root, trashCurrentName),
	}, nil
}

func (t *trashPolicy) enabled() bool {
	return t.interval > 0
}

// moveToTrash moves the named path into .Trash/Current, preserving its
// absolute path below the current directory. It returns false when the trash
// is disabled or the path is already inside the trash, in which case the
// caller should delete it directly.
func (t *trashPolicy) moveToTrash(p string) (bool, error) {
	if !t.enabled() {
		return false, nil
	}

	if _, err := t.client.Stat(p); err != nil {
		return false, err
	}

	qpath := path.Clean(p)
	if strings.HasPrefix(qpath, t.root) {
		return false, nil
	}

	if strings.HasPrefix(path.Dir(t.root), qpath) {
		return false, fmt.Errorf("Cannot move %q to the trash, as it contains the trash", p)
	}

	trashPath := path.Join(t.current, qpath)
	baseTrashPath := path.Join(t.current, path.Dir(qpath))

	var lastErr error
	collisions := 0

	// Hadoop retries twice, to cope with a checkpoint racing with the mkdirs
	// and rename below.
	for attempt := 0; attempt < 2; attempt++ {
		err := t.client.MkdirAll(baseTrashPath, 0700)
		if err != nil && os.IsExist(err) {
			// A file is in the way of the trash path. Hadoop appends the
			// current time to the base path and retries.
			if collisions++; collisions > 100 {
				return false, err
			}
			baseTrashPath += strconv.FormatInt(time.Now().UnixMilli(), 10)
			trashPath = path.Join(baseTrashPath, path.Base(qpath))
			attempt--
			continue
		} else if err != nil {
			lastErr = err
			break
		}

		// If the destination already exists, Hadoop appends the current time
		// in milliseconds until it finds a free name.
		original := trashPath
		for {
			_, statErr := t.client.Stat(trashPath)
			if os.IsNotExist(statErr) {
				break
			} else if statErr != nil {
				lastErr = statErr
				break
			}

			trashPath = original + strconv.FormatInt(time.Now().UnixMilli(), 10)
		}
		if lastErr != nil {
			break
		}

		if err := t.client.Rename(qpath, trashPath); err != nil {
			lastErr = err
			continue
		}

		return true, nil
	}

	if lastErr == nil {
		lastErr = errors.New("unknown error")
	}

	return false, fmt.Errorf("Failed to move %s to trash %s: %s", p, trashPath, lastErr)
}

// createCheckpoint renames .Trash/Current to a timestamped checkpoint.
func (t *trashPolicy) createCheckpoint() error {
	if _, err := t.client.Stat(t.current); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}

	base := path.Join(t.root, time.Now().Format(checkpointFormat))

	for attempt := 0; ; attempt++ {
		checkpoint := base
		if attempt > 0 {
			if attempt > 1000 {
				return fmt.Errorf("Failed to checkpoint trash: %s", checkpoint)
			}
			checkpoint = fmt.Sprintf("%s-%d", base, attempt)
		}

		_, err := t.client.Stat(checkpoint)
		if os.IsNotExist(err) {
			return t.client.Rename(t.current, checkpoint)
		} else if err != nil {
			return err
		}
	}
}

// deleteCheckpoints removes checkpoints older than the trash interval. When
// immediate is set, every checkpoint is removed regardless of age.
func (t *trashPolicy) deleteCheckpoints(immediate bool) error {
	entries, err := t.client.ReadDir(t.root)
	if os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}

	now := time.Now()
	for _, entry := range entries {
		name := entry.Name()
		if name == trashCurrentName {
			continue
		}

		checkpointTime, ok := parseCheckpointTime(name)
		if !ok {
			continue
		}

		if immediate || now.Sub(checkpointTime) > t.interval {
			// Hadoop logs (and ignores) failures to remove a checkpoint.
			_ = t.client.RemoveAll(path.Join(t.root, name))
		}
	}

	return nil
}

func parseCheckpointTime(name string) (time.Time, bool) {
	for _, layout := range []string{checkpointFormat, legacyCheckpointFormat} {
		if len(name) != len(layout) {
			continue
		}

		parsed, err := time.ParseInLocation(layout, name, time.Local)
		if err == nil {
			return parsed, true
		}
	}

	return time.Time{}, false
}

// expunge implements `hdfs expunge`. Without -immediate it removes expired
// checkpoints and then checkpoints the current trash; with -immediate it
// checkpoints the current trash and then removes every checkpoint.
func expunge(immediate bool) {
	client, err := getClient("")
	if err != nil {
		fatal(err)
	}

	conf, err := loadHadoopConf()
	if err != nil {
		fatal(err)
	}

	policy, err := newTrashPolicy(client, conf, false)
	if err != nil {
		fatal(err)
	}

	if immediate {
		if err := policy.createCheckpoint(); err != nil {
			fatal(err)
		}
		if err := policy.deleteCheckpoints(true); err != nil {
			fatal(err)
		}
		return
	}

	if err := policy.deleteCheckpoints(false); err != nil {
		fatal(err)
	}
	if err := policy.createCheckpoint(); err != nil {
		fatal(err)
	}
}

// confirmPrompt prints a yes/no prompt and reads the answer, mirroring
// ToolRunner.confirmPrompt.
func confirmPrompt(prompt string) bool {
	reader := bufio.NewReader(os.Stdin)

	for {
		fmt.Fprintf(os.Stderr, "%s (Y or N) ", prompt)

		line, err := reader.ReadString('\n')
		if err != nil && line == "" {
			return false
		}

		switch strings.ToLower(strings.TrimSpace(line)) {
		case "y", "yes":
			return true
		case "n", "no":
			return false
		}
	}
}

// canBeSafelyDeleted implements rm -safely: when the tree has more files than
// hadoop.shell.safely.delete.limit.num.files, ask for confirmation.
func canBeSafelyDeleted(client *hdfs.Client, conf hadoopconf.HadoopConf, p string) bool {
	limit := int64(defaultSafelyDeleteLimit)
	if value := conf["hadoop.shell.safely.delete.limit.num.files"]; value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid hadoop.shell.safely.delete.limit.num.files %q: %s\n", value, err)
			status = 1
			return false
		}
		limit = parsed
	}

	if limit <= 0 {
		return true
	}

	summary, err := client.GetContentSummary(p)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		status = 1
		return false
	}

	if int64(summary.FileCount()) > limit {
		if !confirmPrompt(fmt.Sprintf("Proceed deleting %d files?", summary.FileCount())) {
			fmt.Fprintf(os.Stderr, "Delete aborted at user request.\n\n")
			return false
		}
	}

	return true
}
