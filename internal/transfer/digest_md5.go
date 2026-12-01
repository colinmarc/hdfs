package transfer

// The digest-md5 handshake itself lives in internal/sasl (it is shared with
// the namenode TOKEN RPC handshake); this file retains the MAC framing and
// key-derivation pieces specific to the datanode transfer protocol.

import (
	"crypto/md5"
	"net"

	"github.com/colinmarc/hdfs/v2/internal/sasl"
)

// digestMD5Conn is a connection that decodes digest-md5 protected messages.
type digestMD5Conn interface {
	net.Conn
	decode(input []byte) ([]byte, error)
}

const (
	saslIntegrityPrefixLength = 4
	macDataLen                = 4
	macHMACLen                = 10
	macMsgTypeLen             = 2
	macSeqNumLen              = 4
)

var macMsgType = [2]byte{0x00, 0x01}

// digestMD5Handshake is an alias for the shared SASL digest-md5 client
// handshake.
type digestMD5Handshake = sasl.DigestMD5Handshake

func lenEncodeBytes(seqnum int) (out [4]byte) {
	out[0] = byte((seqnum >> 24) & 0xFF)
	out[1] = byte((seqnum >> 16) & 0xFF)
	out[2] = byte((seqnum >> 8) & 0xFF)
	out[3] = byte(seqnum & 0xFF)
	return
}

// generateIntegrityKeys derives the digest-md5 integrity keys from A1.
func generateIntegrityKeys(a1 string) ([]byte, []byte) {
	clientIntMagicStr := []byte("Digest session key to client-to-server signing key magic constant")
	serverIntMagicStr := []byte("Digest session key to server-to-client signing key magic constant")

	sum := md5H(a1)
	kic := md5.Sum(append(sum[:], clientIntMagicStr...))
	kis := md5.Sum(append(sum[:], serverIntMagicStr...))

	return kic[:], kis[:]
}

// generatePrivacyKeys derives the digest-md5 privacy (sealing) keys from A1.
func generatePrivacyKeys(a1 string, cipher string) ([]byte, []byte) {
	sum := md5H(a1)
	var n int
	switch cipher {
	case "rc4-40":
		n = 5
	case "rc4-56":
		n = 7
	default:
		n = md5.Size
	}

	kcc := md5.Sum(append(sum[:n],
		[]byte("Digest H(A1) to client-to-server sealing key magic constant")...))
	kcs := md5.Sum(append(sum[:n],
		[]byte("Digest H(A1) to server-to-client sealing key magic constant")...))

	return kcc[:], kcs[:]
}

func md5H(s string) []byte {
	hash := md5.Sum([]byte(s))
	return hash[:]
}
