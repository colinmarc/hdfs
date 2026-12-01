package sasl

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// DigestMD5Handshake implements the client side of the SASL DIGEST-MD5
// mechanism (RFC 2831), as used by Hadoop for token-based authentication
// (both the datanode SASL handshake and the namenode TOKEN RPC handshake).
//
// The handshake is driven by the caller; typically:
//
//	dgst := &sasl.DigestMD5Handshake{AuthID: ..., Passwd: ..., ...}
//	response, err := dgst.ChallengeStep1(serverChallenge)
//	// send response to the server; receive rspauth
//	err = dgst.ChallengeStep2(rspauth)
type DigestMD5Handshake struct {
	// AuthID is the SASL username. For Hadoop token authentication this is
	// the base64-encoded token identifier.
	AuthID []byte
	// Passwd is the SASL password. For Hadoop token authentication this is
	// the base64-encoded token password.
	Passwd string
	// Hostname is the host part of the digest-uri (the SASL server name).
	Hostname string
	// Service is the protocol part of the digest-uri (e.g. "hdfs").
	Service string

	// Cnonce, if set, is used instead of a randomly generated nonce. This
	// exists for testing only.
	Cnonce string

	// PreferredQop, if set, is negotiated instead of the server's default
	// (first offered) choice. It must be one of the QOPs the server offers,
	// or ChallengeStep1 will fail.
	PreferredQop string

	token  *Challenge
	cipher string
}

// challengeStep1 implements step one of RFC 2831: parse the server's
// challenge and produce the client's digest response.
func (d *DigestMD5Handshake) ChallengeStep1(challenge []byte) ([]byte, error) {
	token, err := ParseChallenge(challenge)
	if err != nil {
		return nil, err
	}

	if d.PreferredQop != "" {
		found := false
		for _, offered := range token.Qop {
			if offered == d.PreferredQop {
				found = true
				break
			}
		}

		if !found {
			return nil, fmt.Errorf("server does not offer qop %s (offered: %s)",
				d.PreferredQop, token.Qop)
		}

		token.Qop = Qops{d.PreferredQop}
	}

	d.token = token

	cnonce := d.Cnonce
	if cnonce == "" {
		cnonce, err = genCnonce()
		if err != nil {
			return nil, err
		}
	}
	d.Cnonce = cnonce

	d.cipher = ChooseCipher(d.token.Cipher)
	rspdigest := d.compute(true)

	ret := fmt.Sprintf(`username="%s", realm="%s", nonce="%s", cnonce="%s", nc=%08x, qop=%s, digest-uri="%s/%s", response=%s, charset=utf-8`,
		d.AuthID, d.token.Realm, d.token.Nonce, d.Cnonce, 1, d.token.Qop[0], d.Service, d.Hostname, rspdigest)

	if d.cipher != "" {
		ret += ", cipher=" + d.cipher
	}

	return []byte(ret), nil
}

// challengeStep2 implements step two of RFC 2831: verify the server's
// rspauth digest, proving it shares the same password.
func (d *DigestMD5Handshake) ChallengeStep2(challenge []byte) error {
	rspauth := strings.Split(string(challenge), "=")

	if rspauth[0] != "rspauth" {
		return fmt.Errorf("rspauth not in '%s'", string(challenge))
	}

	if rspauth[1] != d.compute(false) {
		return errors.New("rspauth did not match digest")
	}

	return nil
}

// Qop returns the QOP negotiated during ChallengeStep1 (the first QOP in the
// server's challenge, unless SelectQop was called).
func (d *DigestMD5Handshake) Qop() string {
	if d.token == nil {
		return ""
	}

	return d.token.Qop[0]
}

// OfferedCiphers returns the cipher options advertised by the server in its
// challenge (empty for authentication-only challenges).
func (d *DigestMD5Handshake) OfferedCiphers() []string {
	if d.token == nil {
		return nil
	}

	return d.token.Cipher
}

// OfferedQops returns the QOP options advertised by the server.
func (d *DigestMD5Handshake) OfferedQops() Qops {
	if d.token == nil {
		return nil
	}

	return d.token.Qop
}

// Cipher returns the cipher selected during ChallengeStep1, if any.
func (d *DigestMD5Handshake) Cipher() string {
	return d.cipher
}

// compute implements the computation of md5 digest authentication per RFC 2831.
// The response value computation is defined as:
//
//	    HEX(KD(HEX(H(A1)),
//	      { nonce-value, ":", nc-value, ":", cnonce-value, ":", qop-value,
//	        ":", HEX(H(A2)) }))
//	    A1 = { H({ username-value, ":", realm-value, ":", passwd }),
//	           ":", nonce-value, ":", cnonce-value }
//
//	  If "qop" is "auth":
//
//			 A2 = { "AUTHENTICATE:", digest-uri-value }
//
//	  If "qop" is "auth-int" or "auth-conf":
//
//	      A2 = { "AUTHENTICATE:", digest-uri-value,
//	             ":00000000000000000000000000000000" }
//
//	  Where:
//
//	    - { a, b, ... } is the concatenation of the octet strings a, b, ...
//	    - H(s) is the 16 octet MD5 Hash [RFC1321] of the octet string s
//	    - KD(k, s) is H({k, ":", s})
//	    - HEX(n) is the representation of the 16 octet MD5 hash n as a string of
//	      32 hex digits (with alphabetic characters in lower case)
func (d *DigestMD5Handshake) compute(initial bool) string {
	x := hex.EncodeToString(h(d.A1()))
	y := strings.Join([]string{
		d.token.Nonce,
		fmt.Sprintf("%08x", 1),
		d.Cnonce,
		d.token.Qop[0],
		hex.EncodeToString(h(d.a2(initial))),
	}, ":")
	return hex.EncodeToString(kd(x, y))
}

// A1 returns the RFC 2831 A1 value (the session key material) computed after
// a successful handshake. It is used to derive the integrity and privacy
// keys for the wrapped connection.
func (d *DigestMD5Handshake) A1() string {
	x := h(strings.Join([]string{string(d.AuthID), d.token.Realm, d.Passwd}, ":"))
	return strings.Join([]string{string(x[:]), d.token.Nonce, d.Cnonce}, ":")
}

func (d *DigestMD5Handshake) a2(initial bool) string {
	digestURI := d.Service + "/" + d.Hostname
	var a2 string

	// When validating the server's response-auth, we need to leave out the
	// 'AUTHENTICATE:' prefix.
	if initial {
		a2 = strings.Join([]string{"AUTHENTICATE", digestURI}, ":")
	} else {
		a2 = ":" + digestURI
	}

	if d.token.Qop[0] == QopPrivacy || d.token.Qop[0] == QopIntegrity {
		a2 = a2 + ":00000000000000000000000000000000"
	}

	return a2
}

// Defined this way for testing.
var genCnonce = func() (string, error) {
	ret := make([]byte, 12)
	if _, err := rand.Read(ret); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(ret), nil
}

func h(s string) []byte {
	hash := md5.Sum([]byte(s))
	return hash[:]
}

func kd(k, s string) []byte {
	return h(k + ":" + s)
}

// ChooseCipher selects a cipher from among the options offered by the
// server, preferring the strongest available RC4 variant.
func ChooseCipher(options []string) string {
	s := make(map[string]bool)
	for _, c := range options {
		s[c] = true
	}

	// TODO: Support 3DES

	switch {
	case s["rc4"]:
		return "rc4"
	case s["rc4-56"]:
		return "rc4-56"
	case s["rc4-40"]:
		return "rc4-40"
	default:
		return ""
	}
}
