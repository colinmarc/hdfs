package rpc

// This file implements the RPC protocol spoken by the datanode's IPC server
// (ClientDatanodeProtocol), which is needed for reading files that are still
// under construction: the namenode does not learn the length of the last
// block mid-stream, so readers query the datanode directly for its visible
// length (the equivalent of DFSClient.readBlockLength in the Java client).
//
// Authentication uses the block access token via the SASL TOKEN (DIGEST-MD5)
// mechanism, mirroring how the Java client creates the proxy with the block
// token. If the datanode negotiates integrity or privacy protection, the
// wrapped payloads use the RFC 2831 DIGEST-MD5 format inside RpcSaslProto
// WRAP messages.

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	hadoop "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_common"
	"github.com/colinmarc/hdfs/v2/internal/sasl"
	"google.golang.org/protobuf/proto"
)

const (
	datanodeProtocolClass        = "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol"
	datanodeProtocolClassVersion = 1
)

// DatanodeConnectionOptions represents the configurable options available for
// a DatanodeConnection.
type DatanodeConnectionOptions struct {
	// Address is the host:port of the datanode's IPC server.
	Address string
	// User specifies which HDFS user the client will act as.
	User string
	// BlockToken authenticates the connection (and authorizes the block
	// access). It is required on secure clusters, where the datanode's IPC
	// server only accepts SASL TOKEN authentication using a block access
	// token.
	BlockToken *hadoop.TokenProto
	// DialFunc is used to connect to the datanode. If nil, then
	// (&net.Dialer{}).DialContext is used.
	DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// ReadTimeout is the maximum amount of time to wait for a response from
	// the datanode. A zero value means no timeout.
	ReadTimeout time.Duration
	// WriteTimeout is the maximum amount of time to wait for a request to be
	// written to the datanode. A zero value means no timeout.
	WriteTimeout time.Duration
}

// DatanodeConnection represents an open connection to a single datanode's IPC
// server. Unlike the namenode connection, there is no failover and no lease
// renewal; connections are expected to be short-lived.
type DatanodeConnection struct {
	ClientID []byte

	conn             net.Conn
	transport        transport
	currentRequestID int32

	dialFunc     func(ctx context.Context, network, addr string) (net.Conn, error)
	readTimeout  time.Duration
	writeTimeout time.Duration
}

// NewDatanodeConnection creates a new connection to a datanode's IPC server
// and performs the initial handshake.
func NewDatanodeConnection(options DatanodeConnectionOptions) (*DatanodeConnection, error) {
	clientId := newClientID()
	c := &DatanodeConnection{
		ClientID: clientId,

		transport: &basicTransport{
			clientID: clientId,
			protocol: datanodeProtocolClass,
		},

		dialFunc:     options.DialFunc,
		readTimeout:  options.ReadTimeout,
		writeTimeout: options.WriteTimeout,
	}

	if c.dialFunc == nil {
		c.dialFunc = (&net.Dialer{}).DialContext
	}

	conn, err := c.dialFunc(context.Background(), "tcp", options.Address)
	if err != nil {
		return nil, err
	}

	c.conn = conn

	err = c.setTimeout()
	if err != nil {
		conn.Close()
		return nil, err
	}

	err = c.doDatanodeHandshake(options)
	if err != nil {
		conn.Close()
		return nil, err
	}

	return c, nil
}

// Execute performs an rpc call to the datanode. There is no retry; failures
// are left to the caller (which may want to try another replica).
func (c *DatanodeConnection) Execute(method string, req proto.Message, resp proto.Message) error {
	err := c.setTimeout()
	if err != nil {
		return err
	}

	c.currentRequestID++
	requestID := c.currentRequestID

	err = c.transport.writeRequest(c.conn, method, requestID, req)
	if err != nil {
		return err
	}

	return c.transport.readResponse(c.conn, method, requestID, resp)
}

// Close terminates the connection to the datanode.
func (c *DatanodeConnection) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}

	return nil
}

func (c *DatanodeConnection) setTimeout() error {
	if c.readTimeout > 0 {
		if err := c.conn.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
			return err
		}
	}
	if c.writeTimeout > 0 {
		if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return err
		}
	}

	return nil
}

// doDatanodeHandshake performs the connection handshake: the "hrpc" header,
// SASL token authentication if a block token is available, and the connection
// context.
func (c *DatanodeConnection) doDatanodeHandshake(options DatanodeConnectionOptions) error {
	// Mirror the Java client's IPC behavior, which attempts SASL whenever
	// the connection carries a token, regardless of the cluster's
	// authentication type (Client.Connection: "try SASL if security is
	// enabled or if the ugi contains tokens"). Block tokens are attached to
	// located blocks even on unsecure clusters, and the datanode requires
	// the token identifier to arrive via SASL: its access checks (e.g.
	// getReplicaVisibleLength on block-token-enabled clusters) count the
	// BlockTokenIdentifiers in the connection's UGI, which only the SASL
	// path populates.
	if options.BlockToken != nil && len(options.BlockToken.GetIdentifier()) > 0 {
		err := c.authenticatedHandshake(options)
		if err == nil {
			return nil
		}

		// Clusters with block access tokens disabled reject the SASL
		// handshake outright by closing the connection; retry
		// unauthenticated on a fresh connection.
		c.conn.Close()
		conn, dialErr := c.dialFunc(context.Background(), "tcp", options.Address)
		if dialErr != nil {
			return fmt.Errorf("SASL handshake: %s", err)
		}

		c.conn = conn
		if err := c.setTimeout(); err != nil {
			conn.Close()
			return err
		}
	}

	return c.unauthenticatedHandshake(options)
}

// authenticatedHandshake performs the SASL TOKEN (DIGEST-MD5) handshake with
// the block access token and sends the connection context.
func (c *DatanodeConnection) authenticatedHandshake(options DatanodeConnectionOptions) error {
	rpcHeader := []byte{
		0x68, 0x72, 0x70, 0x63, // "hrpc"
		rpcVersion, serviceClass, saslAuthProtocol,
	}

	_, err := c.conn.Write(rpcHeader)
	if err != nil {
		return err
	}

	wrappedTransport, err := datanodeTokenHandshake(c.conn, c.ClientID, options.BlockToken)
	if err != nil {
		return err
	}

	if wrappedTransport != nil {
		c.transport = wrappedTransport
	}

	// With token authentication the connection context carries no user
	// information at all (ProtoUtil.makeIpcConnectionContext): the SASL
	// exchange itself establishes both the real and the effective user, and
	// the datanode derives them from the authenticated token identifier.
	rrh := newRPCRequestHeader(handshakeCallID, c.ClientID)
	cc := &hadoop.IpcConnectionContextProto{
		Protocol: proto.String(datanodeProtocolClass),
	}

	packet, err := makeRPCPacket(rrh, cc)
	if err != nil {
		return err
	}

	_, err = c.conn.Write(packet)
	return err
}

// unauthenticatedHandshake performs the handshake without SASL authentication.
func (c *DatanodeConnection) unauthenticatedHandshake(options DatanodeConnectionOptions) error {
	rpcHeader := []byte{
		0x68, 0x72, 0x70, 0x63, // "hrpc"
		rpcVersion, serviceClass, noneAuthProtocol,
	}

	_, err := c.conn.Write(rpcHeader)
	if err != nil {
		return err
	}

	// The datanode resolves the effective user in the connection context
	// through KerberosName (User.<init>), which fails for names that carry a
	// host component but no realm (e.g. "user/host" as returned by gokrb5's
	// Credentials.UserName()). Under the default auth_to_local rules the
	// short name is the first component of the principal, so strip the host
	// part the same way the Java client's ugi.getShortName() does.
	user := options.User
	if idx := strings.Index(user, "/"); idx >= 0 {
		user = user[:idx]
	}

	rrh := newRPCRequestHeader(handshakeCallID, c.ClientID)
	cc := &hadoop.IpcConnectionContextProto{
		UserInfo: &hadoop.UserInformationProto{
			EffectiveUser: proto.String(user),
		},
		Protocol: proto.String(datanodeProtocolClass),
	}

	packet, err := makeRPCPacket(rrh, cc)
	if err != nil {
		return err
	}

	_, err = c.conn.Write(packet)
	return err
}

// datanodeTokenHandshake authenticates using the block access token via the
// SASL TOKEN (DIGEST-MD5) mechanism. Unlike the namenode handshake, the qop
// is chosen adaptively: if the datanode offers integrity or privacy, the
// returned transport wraps subsequent RPC payloads in the RFC 2831 DIGEST-MD5
// format (inside RpcSaslProto WRAP messages). If authentication-only was
// negotiated, nil is returned and the plain transport is kept.
func datanodeTokenHandshake(conn net.Conn, clientID []byte, token *hadoop.TokenProto) (transport, error) {
	err := writeSaslRequestTo(conn, clientID, &hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_NEGOTIATE.Enum(),
	})
	if err != nil {
		return nil, err
	}

	resp, err := readSaslResponseFrom(conn, hadoop.RpcSaslProto_NEGOTIATE)
	if err != nil {
		return nil, err
	}

	var tokenAuth *hadoop.RpcSaslProto_SaslAuth
	for _, m := range resp.GetAuths() {
		if m.GetMethod() == "TOKEN" {
			tokenAuth = m
			break
		}
	}

	if tokenAuth == nil {
		return nil, fmt.Errorf("datanode did not offer token authentication")
	}

	if len(tokenAuth.GetChallenge()) == 0 {
		return nil, fmt.Errorf("datanode sent TOKEN authentication without a challenge")
	}

	// Negotiate the weakest qop that still satisfies the datanode. The
	// server's challenge lists the protections it supports (based on
	// hadoop.rpc.protection).
	challenge, err := sasl.ParseChallenge(tokenAuth.GetChallenge())
	if err != nil {
		return nil, err
	}

	qop := chooseOfferedQop(challenge)
	dgst := &sasl.DigestMD5Handshake{
		AuthID:       []byte(base64.StdEncoding.EncodeToString(token.GetIdentifier())),
		Passwd:       base64.StdEncoding.EncodeToString(token.GetPassword()),
		Hostname:     tokenAuth.GetServerId(),
		Service:      tokenAuth.GetProtocol(),
		PreferredQop: qop,
	}

	challengeResponse, err := dgst.ChallengeStep1(tokenAuth.GetChallenge())
	if err != nil {
		return nil, err
	}

	auth := &hadoop.RpcSaslProto_SaslAuth{
		Method:    tokenAuth.Method,
		Mechanism: tokenAuth.Mechanism,
		ServerId:  tokenAuth.ServerId,
		Protocol:  tokenAuth.Protocol,
	}

	err = writeSaslRequestTo(conn, clientID, &hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_INITIATE.Enum(),
		Token: challengeResponse,
		Auths: []*hadoop.RpcSaslProto_SaslAuth{auth},
	})
	if err != nil {
		return nil, err
	}

	// The server either sends its rspauth digest as a CHALLENGE (to be
	// verified), or completes the handshake directly with SUCCESS — the JDK
	// DIGEST-MD5 implementation skips the challenge when no security layer
	// was negotiated. The Java client tolerates both, so we do too.
	resp, err = readSaslMessageFrom(conn)
	if err != nil {
		return nil, err
	}

	switch resp.GetState() {
	case hadoop.RpcSaslProto_CHALLENGE:
		err = dgst.ChallengeStep2(resp.GetToken())
		if err != nil {
			return nil, fmt.Errorf("invalid server response: %s", err)
		}

		err = writeSaslRequestTo(conn, clientID, &hadoop.RpcSaslProto{
			State: hadoop.RpcSaslProto_RESPONSE.Enum(),
		})
		if err != nil {
			return nil, err
		}

		_, err = readSaslResponseFrom(conn, hadoop.RpcSaslProto_SUCCESS)
		if err != nil {
			return nil, err
		}

	case hadoop.RpcSaslProto_SUCCESS:
		// Handshake complete.

	default:
		return nil, fmt.Errorf("unexpected SASL state: %s", resp.GetState().String())
	}

	if qop == sasl.QopAuthentication {
		return nil, nil
	}

	wrap, err := sasl.NewRFC2831Wrap(dgst.A1(), qop, dgst.Cipher())
	if err != nil {
		return nil, err
	}

	return &digestSaslTransport{
		basicTransport: basicTransport{
			clientID: clientID,
			protocol: datanodeProtocolClass,
		},
		conn: conn,
		wrap: wrap,
	}, nil
}

// chooseOfferedQop picks the weakest qop offered by the server. This matches
// the Java client, which by default (hadoop.rpc.protection=authentication)
// requests authentication unless configured otherwise.
func chooseOfferedQop(challenge *sasl.Challenge) string {
	offered := make(map[string]bool)
	for _, q := range challenge.Qop {
		offered[q] = true
	}

	for _, q := range []string{sasl.QopAuthentication, sasl.QopIntegrity, sasl.QopPrivacy} {
		if offered[q] {
			return q
		}
	}

	// Should not happen for a well-formed challenge.
	return challenge.Qop[0]
}

func writeSaslRequestTo(conn net.Conn, clientID []byte, req *hadoop.RpcSaslProto) error {
	rrh := newRPCRequestHeader(saslRpcCallId, clientID)
	packet, err := makeRPCPacket(rrh, req)
	if err != nil {
		return err
	}

	_, err = conn.Write(packet)
	return err
}

func readSaslResponseFrom(conn net.Conn, expectedState hadoop.RpcSaslProto_SaslState) (*hadoop.RpcSaslProto, error) {
	resp, err := readSaslMessageFrom(conn)
	if err != nil {
		return nil, err
	} else if resp.GetState() != expectedState {
		return nil, fmt.Errorf("unexpected SASL state: %s", resp.GetState().String())
	}

	return resp, nil
}

func readSaslMessageFrom(conn net.Conn) (*hadoop.RpcSaslProto, error) {
	rrh := &hadoop.RpcResponseHeaderProto{}
	resp := &hadoop.RpcSaslProto{}
	err := readRPCPacket(conn, rrh, resp)
	if err != nil {
		return nil, err
	} else if int32(rrh.GetCallId()) != saslRpcCallId {
		return nil, errors.New("unexpected sequence number")
	} else if rrh.GetStatus() != hadoop.RpcResponseHeaderProto_SUCCESS {
		return nil, &NamenodeError{
			method:    "sasl",
			message:   rrh.GetErrorMsg(),
			code:      int(rrh.GetErrorDetail()),
			exception: rrh.GetExceptionClassName(),
		}
	}

	return resp, nil
}

// digestSaslTransport implements integrity- or privacy-protected RPC with a
// datanode, where the wrapped payloads use the RFC 2831 DIGEST-MD5 format.
type digestSaslTransport struct {
	basicTransport

	conn net.Conn
	wrap *sasl.RFC2831Wrap
}

func (t *digestSaslTransport) writeRequest(w io.Writer, method string, requestID int32, req proto.Message) error {
	rrh := newRPCRequestHeader(requestID, t.clientID)
	rh := t.requestHeader(method)

	packet, err := makeRPCPacket(rrh, rh, req)
	if err != nil {
		return err
	}

	saslMsg := &hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_WRAP.Enum(),
		Token: t.wrap.Wrap(packet),
	}

	out, err := makeRPCPacket(newRPCRequestHeader(saslRpcCallId, t.clientID), saslMsg)
	if err != nil {
		return err
	}

	_, err = w.Write(out)
	return err
}

func (t *digestSaslTransport) readResponse(r io.Reader, method string, requestID int32, resp proto.Message) error {
	// First, read the sasl payload as a standard rpc response.
	saslMsg := hadoop.RpcSaslProto{}
	err := t.basicTransport.readResponse(r, method, saslRpcCallId, &saslMsg)
	if err != nil {
		return err
	} else if saslMsg.GetState() != hadoop.RpcSaslProto_WRAP {
		return fmt.Errorf("unexpected SASL state: %s", saslMsg.GetState().String())
	}

	payload, err := t.wrap.Unwrap(saslMsg.GetToken())
	if err != nil {
		return err
	}

	rrh := &hadoop.RpcResponseHeaderProto{}
	err = readRPCPacket(bytes.NewReader(payload), rrh, resp)
	if err != nil {
		return err
	} else if int32(rrh.GetCallId()) != requestID {
		return errUnexpectedSequenceNumber
	} else if rrh.GetStatus() != hadoop.RpcResponseHeaderProto_SUCCESS {
		return &NamenodeError{
			method:    method,
			message:   rrh.GetErrorMsg(),
			code:      int(rrh.GetErrorDetail()),
			exception: rrh.GetExceptionClassName(),
		}
	}

	return nil
}
