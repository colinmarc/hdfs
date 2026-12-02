package sasl

// RFC 2831 integrity/privacy (wrap) support for SASL DIGEST-MD5 connections.
// The Hadoop RPC framework carries these wrapped blobs inside RpcSaslProto
// WRAP messages (for the kerberos transport, see internal/rpc/sasl_transport).

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rc4"
	"encoding/binary"
	"errors"
)

const (
	macHMACLen    = 10
	macMsgTypeLen = 2
	macSeqNumLen  = 4
)

// macMsgType is the RFC 2831 message type constant (version 0x0100).
var macMsgType = []byte{0x00, 0x01}

// RFC2831Wrap seals and unseals messages for a DIGEST-MD5 connection that
// negotiated integrity (auth-int) or privacy (auth-conf) protection.
type RFC2831Wrap struct {
	qop string

	kic, kis []byte

	kcc, kcs  []byte
	encryptor *rc4.Cipher
	decryptor *rc4.Cipher

	sendSeqNum int
	readSeqNum int
}

// NewRFC2831Wrap derives the signing/sealing keys from the RFC 2831 A1 value
// for the given negotiated qop ("auth-int" or "auth-conf"). The cipher is the
// one selected during the handshake; it is ignored for auth-int.
func NewRFC2831Wrap(a1 string, qop string, cipher string) (*RFC2831Wrap, error) {
	w := &RFC2831Wrap{qop: qop}

	w.kic, w.kis = integrityKeys(a1)
	if qop != QopIntegrity && qop != QopPrivacy {
		return nil, errors.New("cannot wrap: negotiated qop does not protect data")
	}

	if qop == QopPrivacy {
		w.kcc, w.kcs = privacyKeys(a1, cipher)
		encryptor, err := rc4.NewCipher(w.kcc)
		if err != nil {
			return nil, err
		}

		decryptor, err := rc4.NewCipher(w.kcs)
		if err != nil {
			return nil, err
		}

		w.encryptor = encryptor
		w.decryptor = decryptor
	}

	return w, nil
}

// Wrap produces a single RFC 2831 wrapped message: [msg|hmac|msgType|seqnum],
// with [msg|hmac] encrypted first if privacy was negotiated.
func (w *RFC2831Wrap) Wrap(msg []byte) []byte {
	seq := seqNumBytes(w.sendSeqNum)
	out := make([]byte, 0, len(msg)+macHMACLen+macMsgTypeLen+macSeqNumLen)

	// The HMAC is computed over the plaintext message.
	mac := hmac.New(md5.New, w.kic)
	mac.Write(seq[:])
	mac.Write(msg)

	out = append(out, msg...)
	out = append(out, mac.Sum(nil)[:macHMACLen]...)

	if w.qop == QopPrivacy {
		w.encryptor.XORKeyStream(out, out)
	}

	out = append(out, macMsgType...)
	out = append(out, seq[:]...)
	w.sendSeqNum++

	return out
}

// Unwrap verifies and decodes a single RFC 2831 wrapped message. The input
// must be exactly one wrapped message.
func (w *RFC2831Wrap) Unwrap(input []byte) ([]byte, error) {
	if len(input) < macMsgTypeLen+macSeqNumLen+macHMACLen {
		return nil, errors.New("digest-md5 wrapped message is too short")
	}

	seqNumStart := len(input) - macSeqNumLen
	msgTypeStart := seqNumStart - macMsgTypeLen

	if !bytes.Equal(macMsgType, input[msgTypeStart:seqNumStart]) {
		return nil, errors.New("digest-md5 wrapped message has an invalid message type")
	}

	seq := seqNumBytes(w.readSeqNum)
	if !bytes.Equal(seq[:], input[seqNumStart:]) {
		return nil, errors.New("digest-md5 wrapped message has an invalid sequence number")
	}

	payload := make([]byte, len(input)-macMsgTypeLen-macSeqNumLen)
	copy(payload, input[:len(payload)])

	if w.qop == QopPrivacy {
		w.decryptor.XORKeyStream(payload, payload)
	}

	dataLen := len(payload) - macHMACLen
	msg := payload[:dataLen]
	wireMAC := payload[dataLen:]

	mac := hmac.New(md5.New, w.kis)
	mac.Write(seq[:])
	mac.Write(msg)

	if !bytes.Equal(mac.Sum(nil)[:macHMACLen], wireMAC) {
		return nil, errors.New("digest-md5 wrapped message failed the integrity check")
	}

	w.readSeqNum++
	return msg, nil
}

func seqNumBytes(seqnum int) [4]byte {
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], uint32(seqnum))
	return out
}

// integrityKeys derives the digest-md5 integrity keys from A1.
func integrityKeys(a1 string) ([]byte, []byte) {
	clientIntMagicStr := []byte("Digest session key to client-to-server signing key magic constant")
	serverIntMagicStr := []byte("Digest session key to server-to-client signing key magic constant")

	sum := h(a1)
	kic := md5.Sum(append(sum[:], clientIntMagicStr...))
	kis := md5.Sum(append(sum[:], serverIntMagicStr...))

	return kic[:], kis[:]
}

// privacyKeys derives the digest-md5 privacy (sealing) keys from A1.
func privacyKeys(a1 string, cipher string) ([]byte, []byte) {
	sum := h(a1)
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
