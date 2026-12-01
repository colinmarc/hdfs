package rpc

import (
	"errors"
	"net"
	"testing"
	"time"

	hdfs "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// startBlackholeServer listens on a local port and accepts connections without
// reading or writing anything. This simulates a namenode that accepts a TCP
// connection but never responds.
func startBlackholeServer(t *testing.T) (string, func()) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	done := make(chan struct{})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			go func(conn net.Conn) {
				<-done
				conn.Close()
			}(conn)
		}
	}()

	return ln.Addr().String(), func() {
		close(done)
		ln.Close()
	}
}

func TestNamenodeReadTimeout(t *testing.T) {
	addr, stop := startBlackholeServer(t)
	defer stop()

	c, err := NewNamenodeConnection(NamenodeConnectionOptions{
		Addresses:   []string{addr},
		User:        "test",
		ReadTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()

	req := &hdfs.GetFileInfoRequestProto{Src: proto.String("/")}
	resp := &hdfs.GetFileInfoResponseProto{}

	start := time.Now()
	err = c.Execute("getFileInfo", req, resp)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected Execute to fail when the namenode does not respond")
	}

	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected a network timeout, got: %v", err)
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("Execute returned before the read timeout: %v (err: %v)", elapsed, err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("read timeout was not applied: Execute took %v", elapsed)
	}

	// A timed-out response leaves the stream in an unknown state, so the
	// connection must not be reused.
	if c.conn != nil {
		t.Fatal("expected the connection to be closed after a read timeout")
	}
}

func TestNamenodeDialFailureWithTimeouts(t *testing.T) {
	// Grab a free port and close it, so dialing is guaranteed to fail.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	// This used to panic when a timeout was configured: the connection is nil
	// after a failed dial, and setting a deadline on it dereferences nil.
	_, err = NewNamenodeConnection(NamenodeConnectionOptions{
		Addresses:    []string{addr},
		User:         "test",
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
	})
	if err == nil {
		t.Fatal("expected NewNamenodeConnection to fail when the namenode is unreachable")
	}
}
