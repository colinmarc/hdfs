package hdfs

import "github.com/colinmarc/hdfs/v2/internal/security"

// Token is a Hadoop security token, the equivalent of
// org.apache.hadoop.security.token.Token.
//
// The identifier and password are opaque; they are used as-is (as the SASL
// DIGEST-MD5 authID and password) when authenticating with the namenode and
// datanodes. Tokens are either requested from the namenode with
// Client.GetDelegationToken, or read from a token storage file as written by
// `hdfs fetchdt` (see LoadDelegationTokenFile and LoadCredentialsFile).
type Token = security.Token

// Credentials is a set of tokens and secret keys, the equivalent of
// org.apache.hadoop.security.Credentials. It is the in-memory form of the
// token storage file referenced by HADOOP_TOKEN_FILE_LOCATION.
type Credentials = security.Credentials

// HDFSDelegationTokenKind is the Kind of HDFS delegation tokens, as stored in
// token files and returned by Client.GetDelegationToken.
const HDFSDelegationTokenKind = "HDFS_DELEGATION_TOKEN"

// LoadCredentialsFile reads and parses a Hadoop token storage file, as
// referenced by the HADOOP_TOKEN_FILE_LOCATION environment variable.
//
// Most callers only want the delegation token itself, which
// LoadDelegationTokenFile returns directly.
func LoadCredentialsFile(path string) (*Credentials, error) {
	return security.LoadCredentialsFile(path)
}

// ParseCredentials parses a Hadoop token storage file from memory. See
// LoadCredentialsFile.
func ParseCredentials(data []byte) (*Credentials, error) {
	return security.ParseCredentials(data)
}

// LoadDelegationTokenFile reads the HDFS delegation token out of a token
// storage file, such as one written by `hdfs fetchdt`. It is shorthand for
// LoadCredentialsFile followed by Credentials.GetToken(HDFSDelegationTokenKind).
//
// The returned token can be passed to ClientOptions.Token, or renewed and
// cancelled with Client.RenewDelegationToken and Client.CancelDelegationToken.
func LoadDelegationTokenFile(path string) (*Token, error) {
	creds, err := LoadCredentialsFile(path)
	if err != nil {
		return nil, err
	}

	return creds.GetToken(HDFSDelegationTokenKind)
}
