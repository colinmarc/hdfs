package main

import (
	"fmt"
	"os"
	"strings"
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

// formatBinarySize mirrors Hadoop's TraditionalBinaryPrefix.long2String: it
// chooses the largest binary prefix, prints exact multiples without decimals,
// and otherwise formats with the requested number of decimal places.
func formatBinarySize(size int64, decimalPlaces int) string {
	if size < 0 {
		return "-" + formatBinarySize(-size, decimalPlaces)
	}
	if size < 1024 {
		return fmt.Sprintf("%d", size)
	}

	symbols := []string{"K", "M", "G", "T", "P", "E"}
	value := float64(size)
	prefix := -1
	for value >= 1024 && prefix < len(symbols)-1 {
		value /= 1024
		prefix++
	}

	// Exact multiples are printed without a decimal point.
	divisor := int64(1) << (10 * (prefix + 1))
	if size%divisor == 0 {
		return fmt.Sprintf("%d %s", size/divisor, symbols[prefix])
	}

	format := fmt.Sprintf("%%.%df", decimalPlaces)
	result := fmt.Sprintf(format, value)
	if strings.HasPrefix(result, "1024") && prefix < len(symbols)-1 {
		prefix++
		result = fmt.Sprintf(format, value/1024)
	}

	return fmt.Sprintf("%s %s", result, symbols[prefix])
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
