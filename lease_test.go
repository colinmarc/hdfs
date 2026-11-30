package hdfs

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecoverLeaseClosedFile(t *testing.T) {
	client := getClient(t)
	path := "/_test/recover-lease-closed"
	baleet(t, path)
	t.Cleanup(func() { baleet(t, path) })

	writer, err := client.Create(path)
	require.NoError(t, err)
	_, err = writer.Write([]byte("foo\n"))
	require.NoError(t, err)
	assertClose(t, writer)

	// The namenode reports success for files that are already closed.
	ok, err := client.RecoverLease(path)
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestRecoverLeaseUnderConstruction(t *testing.T) {
	client1 := getClient(t)
	client2 := getClientForUser(t, "gohdfs2")
	dir := "/_test/recover-lease"
	path := dir + "/under-construction"

	baleet(t, dir)
	t.Cleanup(func() { baleet(t, dir) })
	mkdirpMask(t, dir, 0777)

	writer, err := client1.Create(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })

	_, err = writer.Write([]byte("foo\n"))
	require.NoError(t, err)
	// Let gohdfs2 write to the file so it is allowed to recover the lease.
	require.NoError(t, client1.Chmod(path, 0666))

	// The namenode may return false while it recovers the last block, so
	// retry until the file is closed.
	var ok bool
	deadline := time.Now().Add(15 * time.Second)
	for {
		ok, err = client2.RecoverLease(path)
		require.NoError(t, err)
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("lease recovery did not complete")
		}
		time.Sleep(250 * time.Millisecond)
	}

	// The lease was released, so another client can now append to the file.
	writer2, err := client2.Append(path)
	require.NoError(t, err)
	_, err = writer2.Write([]byte("bar\n"))
	require.NoError(t, err)
	assertClose(t, writer2)
}

func TestRecoverLeaseNonexistent(t *testing.T) {
	client := getClient(t)
	path := "/_test/recover-lease-missing"
	baleet(t, path)

	_, err := client.RecoverLease(path)
	assertPathError(t, err, "recover lease", path, os.ErrNotExist)
}

func TestRecoverLeaseWithoutPermission(t *testing.T) {
	client1 := getClient(t)
	client2 := getClientForUser(t, "gohdfs2")
	path := "/_test/recover-lease-denied"

	baleet(t, path)
	t.Cleanup(func() { baleet(t, path) })

	writer, err := client1.Create(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })

	_, err = writer.Write([]byte("foo\n"))
	require.NoError(t, err)
	require.NoError(t, client1.Chmod(path, 0600))

	ok, err := client2.RecoverLease(path)
	assert.False(t, ok)
	assertPathError(t, err, "recover lease", path, os.ErrPermission)
}
