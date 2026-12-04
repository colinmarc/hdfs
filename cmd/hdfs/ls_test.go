package main

import (
	"os"
	"testing"
	"time"
)

var _ os.FileInfo = (*fakeFileInfo)(nil)

// fakeFileInfo implements os.FileInfo, optionally with an AccessTime method
// (mirroring *hdfs.FileInfo).
type fakeFileInfo struct {
	name      string
	modTime   time.Time
	access    time.Time
	hasAccess bool
}

func (fi *fakeFileInfo) Name() string       { return fi.name }
func (fi *fakeFileInfo) Size() int64        { return 0 }
func (fi *fakeFileInfo) Mode() os.FileMode  { return 0644 }
func (fi *fakeFileInfo) ModTime() time.Time { return fi.modTime }
func (fi *fakeFileInfo) IsDir() bool        { return false }
func (fi *fakeFileInfo) Sys() interface{}   { return nil }

func (fi *fakeFileInfo) AccessTime() time.Time {
	if !fi.hasAccess {
		panic("AccessTime called on fake without access time")
	}

	return fi.access
}

func makeTestEntries(modTimes map[string]time.Time, accessTimes map[string]time.Time) []lsEntry {
	entries := make([]lsEntry, 0, len(modTimes))
	for name, mod := range modTimes {
		info := &fakeFileInfo{name: name, modTime: mod}
		if access, ok := accessTimes[name]; ok {
			info.access = access
			info.hasAccess = true
		}

		entries = append(entries, lsEntry{name: name, info: info})
	}

	return entries
}

func names(entries []lsEntry) []string {
	res := make([]string, 0, len(entries))
	for _, entry := range entries {
		res = append(res, entry.name)
	}

	return res
}

func assertNames(t *testing.T, actual []string, expected ...string) {
	t.Helper()
	if len(actual) != len(expected) {
		t.Fatalf("expected %v, got %v", expected, actual)
	}

	for i := range expected {
		if actual[i] != expected[i] {
			t.Fatalf("expected %v, got %v", expected, actual)
		}
	}
}

func TestSortEntriesByNameByDefault(t *testing.T) {
	base := time.Now()
	entries := makeTestEntries(
		map[string]time.Time{
			"c": base.Add(1 * time.Hour),
			"a": base.Add(-1 * time.Hour),
			"b": base,
		},
		nil)

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeName}, entries...)), "a", "b", "c")
}

func TestSortEntriesByModifiedTime(t *testing.T) {
	base := time.Now()
	entries := makeTestEntries(
		map[string]time.Time{
			"old": base.Add(-2 * time.Hour),
			"new": base,
			"mid": base.Add(-1 * time.Hour),
		},
		nil)

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeModified}, entries...)), "new", "mid", "old")
}

func TestSortEntriesTieBreaksByName(t *testing.T) {
	base := time.Now()
	entries := makeTestEntries(
		map[string]time.Time{
			"c": base,
			"a": base,
			"b": base,
		},
		nil)

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeModified}, entries...)), "a", "b", "c")
}

func TestSortEntriesNoSortKeepsOrder(t *testing.T) {
	base := time.Now()
	// Build the entries explicitly: map iteration order is randomized, and
	// this test asserts on the input order being preserved.
	entries := []lsEntry{
		{"oldest", &fakeFileInfo{name: "oldest", modTime: base.Add(-2 * time.Hour)}},
		{"newest", &fakeFileInfo{name: "newest", modTime: base}},
		{"middle", &fakeFileInfo{name: "middle", modTime: base.Add(-1 * time.Hour)}},
	}

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeModified, noSort: true}, entries...)), "oldest", "newest", "middle")
}

func TestSortEntriesByAccessTime(t *testing.T) {
	base := time.Now()
	entries := makeTestEntries(
		map[string]time.Time{
			"a": base,
			"b": base,
		},
		map[string]time.Time{
			"a": base.Add(-3 * time.Hour),
			"b": base.Add(-1 * time.Hour),
		})

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeAccess}, entries...)), "b", "a")
}

// Access time tracking is commonly disabled on the namenode
// (dfs.namenode.accesstime.precision = 0), in which case all access times are
// zero and sorting falls back to modification time.
func TestSortEntriesAccessTimeFallsBackToModTime(t *testing.T) {
	base := time.Now()
	entries := makeTestEntries(
		map[string]time.Time{
			"old": base.Add(-2 * time.Hour),
			"new": base,
		},
		map[string]time.Time{
			"old": {},
			"new": {},
		})

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeAccess}, entries...)), "new", "old")
}

// The HDFS protocol doesn't expose ctime, so -c behaves like -t.
func TestSortEntriesChangedTimeFallsBackToModTime(t *testing.T) {
	base := time.Now()
	entries := makeTestEntries(
		map[string]time.Time{
			"old": base.Add(-2 * time.Hour),
			"new": base,
		},
		nil)

	assertNames(t, names(sortEntries(lsOptions{timeMode: lsTimeChanged}, entries...)), "new", "old")
}
