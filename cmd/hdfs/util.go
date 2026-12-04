package main

import (
	"fmt"
	"os"
)

// hdfsPermissions converts an os.FileMode to the low permission bits used by
// HDFS, including the setuid, setgid, and sticky bits.
func hdfsPermissions(mode os.FileMode) os.FileMode {
	permissions := mode.Perm()
	if mode&os.ModeSetuid != 0 {
		permissions |= 04000
	}
	if mode&os.ModeSetgid != 0 {
		permissions |= 02000
	}
	if mode&os.ModeSticky != 0 {
		permissions |= 01000
	}

	return permissions
}

func formatBytes(i uint64) string {
	switch {
	case i > (1024 * 1024 * 1024 * 1024):
		return fmt.Sprintf("%#.1fT", float64(i)/1024/1024/1024/1024)
	case i > (1024 * 1024 * 1024):
		return fmt.Sprintf("%#.1fG", float64(i)/1024/1024/1024)
	case i > (1024 * 1024):
		return fmt.Sprintf("%#.1fM", float64(i)/1024/1024)
	case i > 1024:
		return fmt.Sprintf("%#.1fK", float64(i)/1024)
	default:
		return fmt.Sprintf("%dB", i)
	}
}
