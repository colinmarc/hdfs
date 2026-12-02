package rpc

import (
	"encoding/base64"
	"fmt"

	hadoop "github.com/colinmarc/hdfs/v2/internal/protocol/hadoop_common"
	"github.com/colinmarc/hdfs/v2/internal/sasl"
)

var errTokenNotSupported = fmt.Errorf("namenode did not offer token authentication")

// doTokenHandshake authenticates with the namenode using an HDFS delegation
// token, via the SASL TOKEN (DIGEST-MD5) mechanism. This mirrors the flow of
// org.apache.hadoop.security.SaslRpcClient:
//
//	client -> NEGOTIATE
//	server -> NEGOTIATE (TOKEN auth entry, with a DIGEST-MD5 challenge)
//	client -> INITIATE  (auth entry with the challenge cleared, plus the
//	                     digest-md5 response to the challenge)
//	server -> CHALLENGE (the server's rspauth digest, to verify it has the
//	                     same password)
//	client -> RESPONSE  (empty)
//	server -> SUCCESS
//
// Note that, unlike the java client, only QOP 'authentication' is currently
// supported; a cluster configured with hadoop.rpc.protection of 'integrity'
// or 'privacy' will fail to negotiate.
func (c *NamenodeConnection) doTokenHandshake() error {
	err := c.writeSaslRequest(&hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_NEGOTIATE.Enum(),
	})
	if err != nil {
		return err
	}

	resp, err := c.readSaslResponse(hadoop.RpcSaslProto_NEGOTIATE)
	if err != nil {
		return err
	}

	var tokenAuth *hadoop.RpcSaslProto_SaslAuth
	for _, m := range resp.GetAuths() {
		if m.GetMethod() == "TOKEN" {
			tokenAuth = m
			break
		}
	}

	if tokenAuth == nil {
		return errTokenNotSupported
	}

	if len(tokenAuth.GetChallenge()) == 0 {
		return fmt.Errorf("namenode sent TOKEN authentication without a challenge")
	}

	dgst := &sasl.DigestMD5Handshake{
		AuthID:       []byte(base64.StdEncoding.EncodeToString(c.delegationToken.GetIdentifier())),
		Passwd:       base64.StdEncoding.EncodeToString(c.delegationToken.GetPassword()),
		Hostname:     tokenAuth.GetServerId(),
		Service:      tokenAuth.GetProtocol(),
		PreferredQop: sasl.QopAuthentication,
	}

	challengeResponse, err := dgst.ChallengeStep1(tokenAuth.GetChallenge())
	if err != nil {
		return err
	}

	// The INITIATE message carries the auth entry with the challenge cleared,
	// plus the digest-md5 response.
	auth := &hadoop.RpcSaslProto_SaslAuth{
		Method:    tokenAuth.Method,
		Mechanism: tokenAuth.Mechanism,
		ServerId:  tokenAuth.ServerId,
		Protocol:  tokenAuth.Protocol,
	}

	err = c.writeSaslRequest(&hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_INITIATE.Enum(),
		Token: challengeResponse,
		Auths: []*hadoop.RpcSaslProto_SaslAuth{auth},
	})
	if err != nil {
		return err
	}

	// The server replies with its own digest (rspauth), proving it shares the
	// token secret.
	resp, err = c.readSaslResponse(hadoop.RpcSaslProto_CHALLENGE)
	if err != nil {
		return err
	}

	err = dgst.ChallengeStep2(resp.GetToken())
	if err != nil {
		return fmt.Errorf("invalid server response: %s", err)
	}

	// The final response is empty; the server follows up with a SUCCESS.
	err = c.writeSaslRequest(&hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_RESPONSE.Enum(),
	})
	if err != nil {
		return err
	}

	// Read the final response. If it's a SUCCESS, then we're done here.
	_, err = c.readSaslResponse(hadoop.RpcSaslProto_SUCCESS)
	return err
}
