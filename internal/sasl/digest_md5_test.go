package sasl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMD5DigestResponse(t *testing.T) {
	dgst := &DigestMD5Handshake{
		Passwd:   "secret",
		AuthID:   []byte("chris"),
		Hostname: "elwood.innosoft.com",
		Service:  "imap",

		// example pulled from page 19 of RFC 2831
		Cnonce: "OA6MHXh6VqTrRk",
	}

	challenge := `realm="elwood.innosoft.com", nonce="OA6MG9tEQGm2hh", qop="auth", algorithm=md5-sess, charset=utf-8, cipher="rc4"`
	ret, err := dgst.ChallengeStep1([]byte(challenge))
	require.NoError(t, err)
	assert.Equal(t, []byte(`username="chris", realm="elwood.innosoft.com", nonce="OA6MG9tEQGm2hh", cnonce="OA6MHXh6VqTrRk", nc=00000001, qop=auth, digest-uri="imap/elwood.innosoft.com", response=d388dad90d4bbd760a152321f2143af7, charset=utf-8, cipher=rc4`), ret)
	assert.Equal(t, "rc4", dgst.Cipher())
	assert.Equal(t, Qops{QopAuthentication}, dgst.OfferedQops())
	assert.Equal(t, QopAuthentication, dgst.Qop())
}

func TestMD5DigestRspAuth(t *testing.T) {
	dgst := &DigestMD5Handshake{
		Passwd:   "secret",
		AuthID:   []byte("chris"),
		Hostname: "elwood.innosoft.com",
		Service:  "imap",
		Cnonce:   "OA6MHXh6VqTrRk",
	}

	// example pulled from page 19 of RFC 2831
	challenge := `realm="elwood.innosoft.com", nonce="OA6MG9tEQGm2hh", qop="auth", algorithm=md5-sess, charset=utf-8, cipher="rc4"`
	_, err := dgst.ChallengeStep1([]byte(challenge))
	require.NoError(t, err)

	// evaluate the rspauth as per the example in RFC 2831
	err = dgst.ChallengeStep2([]byte("rspauth=ea40f60335c427b5527b84dbabcdfffd"))
	assert.NoError(t, err)
}

func TestPreferredQop(t *testing.T) {
	dgst := &DigestMD5Handshake{
		Passwd:   "secret",
		AuthID:   []byte("chris"),
		Hostname: "elwood.innosoft.com",
		Service:  "imap",
		Cnonce:   "OA6MHXh6VqTrRk",

		PreferredQop: QopAuthentication,
	}

	// The server offers integrity and privacy too, but the preference wins.
	challenge := `realm="elwood.innosoft.com", nonce="OA6MG9tEQGm2hh", qop="auth-conf,auth-int,auth", algorithm=md5-sess, charset=utf-8`
	ret, err := dgst.ChallengeStep1([]byte(challenge))
	require.NoError(t, err)
	assert.Contains(t, string(ret), "qop=auth,")
	assert.Equal(t, QopAuthentication, dgst.Qop())

	// A preference the server doesn't offer is an error.
	bad := &DigestMD5Handshake{PreferredQop: "auth-foo"}
	_, err = bad.ChallengeStep1([]byte(challenge))
	assert.Error(t, err)
}
