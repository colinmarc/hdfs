// This test lives in an external package on purpose: it verifies that the
// public token API (types, aliases and loaders) is usable from outside the
// module, without access to the internal packages.
package hdfs_test

import (
	"os"
	"path/filepath"
	"testing"

	hdfs "github.com/colinmarc/hdfs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tokenFileBytes assembles a minimal token storage file holding a single
// HDFS_DELEGATION_TOKEN, in the format written by
// org.apache.hadoop.security.Credentials.
func tokenFileBytes() []byte {
	var buf []byte

	text := func(s string) []byte {
		return append([]byte{byte(len(s))}, s...)
	}

	buf = append(buf, "HDTS"...)
	buf = append(buf, 0x00) // WRITABLE serialization
	buf = append(buf, 0x01) // one token

	buf = append(buf, text("nn")...)                         // alias
	buf = append(buf, text("0123456789")...)                 // identifier
	buf = append(buf, text("secret")...)                     // password
	buf = append(buf, text(hdfs.HDFSDelegationTokenKind)...) // kind
	buf = append(buf, text("nn:9000")...)                    // service
	buf = append(buf, 0x00)                                  // no secret keys

	return buf
}

func TestPublicTokenAPI(t *testing.T) {
	data := tokenFileBytes()
	path := filepath.Join(t.TempDir(), "tokens")
	require.NoError(t, os.WriteFile(path, data, 0600))

	// Load via the credentials API and pick the token out by kind.
	creds, err := hdfs.LoadCredentialsFile(path)
	require.NoError(t, err)
	require.Len(t, creds.Tokens, 1)

	token, err := creds.GetToken(hdfs.HDFSDelegationTokenKind)
	require.NoError(t, err)
	assert.Equal(t, []byte("0123456789"), token.Identifier)
	assert.Equal(t, []byte("secret"), token.Password)
	assert.Equal(t, "nn:9000", token.Service)

	// The one-shot loader returns the same token.
	loaded, err := hdfs.LoadDelegationTokenFile(path)
	require.NoError(t, err)
	assert.Equal(t, token.Identifier, loaded.Identifier)

	// Parsing from memory works too.
	parsed, err := hdfs.ParseCredentials(data)
	require.NoError(t, err)
	assert.Len(t, parsed.Tokens, 1)

	// Tokens can also be constructed directly and handed to the client, which
	// is what allows callers to inject a token obtained out of band.
	inline := &hdfs.Token{
		Identifier: loaded.Identifier,
		Password:   loaded.Password,
		Kind:       hdfs.HDFSDelegationTokenKind,
		Service:    loaded.Service,
	}
	options := hdfs.ClientOptions{Token: inline}
	assert.Equal(t, inline, options.Token)

	// A missing token file surfaces as an error.
	_, err = hdfs.LoadDelegationTokenFile(filepath.Join(t.TempDir(), "missing"))
	assert.Error(t, err)
}
