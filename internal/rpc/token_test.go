package rpc

import (
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"net"
	"regexp"
	"strings"
	"testing"
	"time"

	hadoop "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testToken is a fake HDFS delegation token shared by the client and the
// fake namenode below.
var testToken = &hadoop.TokenProto{
	Identifier: []byte("fake-delegation-token-identifier-42"),
	Password:   []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x11, 0x22, 0x33},
}

const (
	testSaslProtocol  = "org.apache.hadoop.hdfs.protocol.ClientProtocol"
	testSaslServerId  = "localhost"
	testSaslChallenge = `realm="localhost", nonce="TESTNONCE12345", qop="auth", algorithm=md5-sess, charset=utf-8`
)

// serverDigest computes the digest-md5 response the way the server would,
// per RFC 2831, using the client's advertised parameters. When serverVerify
// is true, the A2 term is the response-auth variant (no AUTHENTICATE prefix).
func serverDigest(username string, password []byte, realm, nonce, cnonce, qop, digestURI string, serverVerify bool) string {
	a1 := strings.Join([]string{
		md5Sum(username + ":" + realm + ":" + base64.StdEncoding.EncodeToString(password)),
		nonce,
		cnonce,
	}, ":")
	a2 := ":" + digestURI
	if !serverVerify {
		a2 = "AUTHENTICATE:" + digestURI
	}
	if qop != "auth" {
		a2 += ":00000000000000000000000000000000"
	}

	y := strings.Join([]string{nonce, "00000001", cnonce, qop, hexOfMD5(a2)}, ":")
	return hexOfMD5(hexOfMD5(a1) + ":" + y)
}

func hexOfMD5(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func md5Sum(s string) string {
	sum := md5.Sum([]byte(s))
	return string(sum[:])
}

var paramRegexp = regexp.MustCompile(`([a-z-]+)=("([^"]*)"|([^,]*))`)

// parseDigestResponse parses the client's digest-md5 response string.
func parseDigestResponse(response string) map[string]string {
	params := make(map[string]string)
	for _, m := range paramRegexp.FindAllStringSubmatch(response, -1) {
		val := m[3]
		if val == "" {
			val = m[4]
		}

		params[m[1]] = val
	}

	return params
}

// fakeTokenNamenode runs a minimal SASL TOKEN namenode handshake over conn,
// verifying the client's digest math and conventions. It returns the client's
// digest response parameters for further assertions.
func fakeTokenNamenode(t *testing.T, conn net.Conn) map[string]string {
	t.Helper()

	// Note: the "hrpc" connection header is written by
	// doNamenodeHandshake, before the SASL handshake starts; the fake server
	// below speaks to doTokenHandshake directly, so it starts at the
	// NEGOTIATE request.

	// Read the NEGOTIATE request.
	rrh := &hadoop.RpcRequestHeaderProto{}
	req := &hadoop.RpcSaslProto{}
	err := readRPCPacket(conn, rrh, req)
	require.NoError(t, err)
	require.Equal(t, hadoop.RpcSaslProto_NEGOTIATE, req.GetState())

	// Reply with a TOKEN auth entry, including the initial challenge.
	resp := &hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_NEGOTIATE.Enum(),
		Auths: []*hadoop.RpcSaslProto_SaslAuth{{
			Method:    protoString("TOKEN"),
			Mechanism: protoString("DIGEST-MD5"),
			ServerId:  protoString(testSaslServerId),
			Protocol:  protoString(testSaslProtocol),
			Challenge: []byte(testSaslChallenge),
		}},
	}

	packet, err := makeRPCPacket(newSaslResponseHeader(), resp)
	require.NoError(t, err)
	conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_, err = conn.Write(packet)
	require.NoError(t, err)

	// Read the INITIATE; the digest response must verify against the shared
	// token password.
	rrh = &hadoop.RpcRequestHeaderProto{}
	initiate := &hadoop.RpcSaslProto{}
	err = readRPCPacket(conn, rrh, initiate)
	require.NoError(t, err)
	require.Equal(t, hadoop.RpcSaslProto_INITIATE, initiate.GetState())

	auths := initiate.GetAuths()
	require.Len(t, auths, 1)
	assert.Equal(t, "TOKEN", auths[0].GetMethod())
	assert.Empty(t, auths[0].GetChallenge(), "challenge must be cleared in INITIATE")

	params := parseDigestResponse(string(initiate.GetToken()))
	require.Contains(t, params, "username")
	require.Contains(t, params, "response")

	expectedUsername := base64.StdEncoding.EncodeToString(testToken.GetIdentifier())
	assert.Equal(t, expectedUsername, params["username"], "username must be base64(token identifier)")

	digestURI := testSaslProtocol + "/" + testSaslServerId
	expected := serverDigest(expectedUsername, testToken.GetPassword(),
		params["realm"], params["nonce"], params["cnonce"], params["qop"], digestURI, false)
	assert.Equal(t, expected, params["response"], "client digest must match the server's computation")

	// Reply with the rspauth challenge.
	rspauth := serverDigest(expectedUsername, testToken.GetPassword(),
		params["realm"], params["nonce"], params["cnonce"], params["qop"], digestURI, true)
	resp = &hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_CHALLENGE.Enum(),
		Token: []byte("rspauth=" + rspauth),
	}

	packet, err = makeRPCPacket(newSaslResponseHeader(), resp)
	require.NoError(t, err)
	_, err = conn.Write(packet)
	require.NoError(t, err)

	// Read the (empty) RESPONSE.
	rrh = &hadoop.RpcRequestHeaderProto{}
	final := &hadoop.RpcSaslProto{}
	err = readRPCPacket(conn, rrh, final)
	require.NoError(t, err)
	require.Equal(t, hadoop.RpcSaslProto_RESPONSE, final.GetState())

	// Finish up with a SUCCESS.
	resp = &hadoop.RpcSaslProto{State: hadoop.RpcSaslProto_SUCCESS.Enum()}
	packet, err = makeRPCPacket(newSaslResponseHeader(), resp)
	require.NoError(t, err)
	_, err = conn.Write(packet)
	require.NoError(t, err)

	return params
}

func newSaslResponseHeader() *hadoop.RpcResponseHeaderProto {
	return &hadoop.RpcResponseHeaderProto{
		CallId: uint32Ptr(0xFFFFFFDF), // -33 (saslRpcCallId) as uint32
		Status: hadoop.RpcResponseHeaderProto_SUCCESS.Enum(),
	}
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}

	return total, nil
}

func TestDoTokenHandshake(t *testing.T) {
	server, client := net.Pipe()

	done := make(chan map[string]string, 1)
	go func() {
		defer server.Close()
		done <- fakeTokenNamenode(t, server)
	}()

	c := &NamenodeConnection{
		ClientID:        []byte("test-client-id"),
		conn:            client,
		delegationToken: testToken,
	}

	err := c.doTokenHandshake()
	require.NoError(t, err)

	params := <-done
	assert.Equal(t, "auth", params["qop"], "must negotiate plain authentication")
	assert.Equal(t, "TESTNONCE12345", params["nonce"], "must echo the server's nonce")

	// The client should close its end when the handshake is done.
	client.Close()
}

func TestDoTokenHandshakeNoTokenMechanism(t *testing.T) {
	server, client := net.Pipe()

	go func() {
		defer server.Close()

		rrh := &hadoop.RpcRequestHeaderProto{}
		req := &hadoop.RpcSaslProto{}
		_ = readRPCPacket(server, rrh, req)

		resp := &hadoop.RpcSaslProto{
			State: hadoop.RpcSaslProto_NEGOTIATE.Enum(),
			Auths: []*hadoop.RpcSaslProto_SaslAuth{{
				Method:    protoString("KERBEROS"),
				Mechanism: protoString("GSSAPI"),
			}},
		}

		packet, _ := makeRPCPacket(newSaslResponseHeader(), resp)
		_, _ = server.Write(packet)
	}()

	c := &NamenodeConnection{
		ClientID:        []byte("test-client-id"),
		conn:            client,
		delegationToken: testToken,
	}

	err := c.doTokenHandshake()
	require.Error(t, err)
	assert.Contains(t, err.Error(), errTokenNotSupported.Error())

	client.Close()
}

func TestDoTokenHandshakeIntegrityRequired(t *testing.T) {
	// The server only offers integrity/privacy; plain authentication must
	// fail rather than silently downgrade.
	server, client := net.Pipe()

	go func() {
		defer server.Close()

		rrh := &hadoop.RpcRequestHeaderProto{}
		req := &hadoop.RpcSaslProto{}
		_ = readRPCPacket(server, rrh, req)

		resp := &hadoop.RpcSaslProto{
			State: hadoop.RpcSaslProto_NEGOTIATE.Enum(),
			Auths: []*hadoop.RpcSaslProto_SaslAuth{{
				Method:    protoString("TOKEN"),
				Mechanism: protoString("DIGEST-MD5"),
				ServerId:  protoString(testSaslServerId),
				Protocol:  protoString(testSaslProtocol),
				Challenge: []byte(`realm="localhost", nonce="TESTNONCE12345", qop="auth-int,auth-conf", algorithm=md5-sess, charset=utf-8`),
			}},
		}

		packet, _ := makeRPCPacket(newSaslResponseHeader(), resp)
		_, _ = server.Write(packet)
	}()

	c := &NamenodeConnection{
		ClientID:        []byte("test-client-id"),
		conn:            client,
		delegationToken: testToken,
	}

	err := c.doTokenHandshake()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "qop auth")

	client.Close()
}

func protoString(s string) *string {
	return &s
}

func uint32Ptr(v uint32) *uint32 {
	return &v
}
