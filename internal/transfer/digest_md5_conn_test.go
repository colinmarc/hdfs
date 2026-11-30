package transfer

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rc4"
	"encoding/binary"
	"hash"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bytesConn is a read-only net.Conn backed by a byte slice.
type bytesConn struct {
	r *bytes.Reader
}

func (c *bytesConn) Read(b []byte) (int, error)       { return c.r.Read(b) }
func (c *bytesConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *bytesConn) Close() error                     { return nil }
func (c *bytesConn) LocalAddr() net.Addr              { return nil }
func (c *bytesConn) RemoteAddr() net.Addr             { return nil }
func (c *bytesConn) SetDeadline(time.Time) error      { return nil }
func (c *bytesConn) SetReadDeadline(time.Time) error  { return nil }
func (c *bytesConn) SetWriteDeadline(time.Time) error { return nil }

func integrityFrame(mac hash.Hash, seqNum int, data []byte) []byte {
	seq := lenEncodeBytes(seqNum)
	h := msgHMAC(mac, seq, data)

	var buf bytes.Buffer
	binary.Write(&buf, binary.BigEndian, int32(len(data)+macHMACLen+macMsgTypeLen+macSeqNumLen))
	buf.Write(data)
	buf.Write(h)
	buf.Write(macMsgType[:])
	binary.Write(&buf, binary.BigEndian, int32(seqNum))

	return buf.Bytes()
}

// readAllShort mimics callers which read into small buffers and trust the
// returned count.
func readAllShort(t *testing.T, r io.Reader) []byte {
	t.Helper()

	var out []byte
	buf := make([]byte, 5)
	for {
		n, err := r.Read(buf)
		out = append(out, buf[:n]...)
		if err == io.EOF {
			return out
		}
		require.NoError(t, err)
	}
}

func TestDigestMD5IntegrityConnShortRead(t *testing.T) {
	key := []byte("integrity key")
	payloads := [][]byte{[]byte("0123456"), []byte("abcdefg")}

	mac := hmac.New(md5.New, key)
	var frames []byte
	for i, p := range payloads {
		frames = append(frames, integrityFrame(mac, i, p)...)
	}

	conn := &digestMD5IntegrityConn{
		conn:      &bytesConn{r: bytes.NewReader(frames)},
		encodeMAC: hmac.New(md5.New, key),
		decodeMAC: hmac.New(md5.New, key),
	}

	assert.Equal(t, "0123456abcdefg", string(readAllShort(t, conn)))
}

func TestDigestMD5PrivacyConnShortRead(t *testing.T) {
	key := []byte("privacy key")
	payloads := [][]byte{[]byte("0123456"), []byte("abcdefg")}

	encryptor, err := rc4.NewCipher(key)
	require.NoError(t, err)
	mac := hmac.New(md5.New, key)

	var frames []byte
	for i, p := range payloads {
		seq := lenEncodeBytes(i)
		h := msgHMAC(mac, seq, p)

		plain := append(append([]byte{}, p...), h...)
		encrypted := make([]byte, len(plain))
		encryptor.XORKeyStream(encrypted, plain)

		var buf bytes.Buffer
		binary.Write(&buf, binary.BigEndian, int32(len(encrypted)+macMsgTypeLen+macSeqNumLen))
		buf.Write(encrypted)
		buf.Write(macMsgType[:])
		binary.Write(&buf, binary.BigEndian, int32(i))
		frames = append(frames, buf.Bytes()...)
	}

	decryptor, err := rc4.NewCipher(key)
	require.NoError(t, err)

	conn := &digestMD5PrivacyConn{
		conn:      &bytesConn{r: bytes.NewReader(frames)},
		encodeMAC: hmac.New(md5.New, key),
		decodeMAC: hmac.New(md5.New, key),
		decryptor: decryptor,
	}

	assert.Equal(t, "0123456abcdefg", string(readAllShort(t, conn)))
}
