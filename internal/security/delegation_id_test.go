package security

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseDelegationTokenIdentifier(t *testing.T) {
	// Assembled per AbstractDelegationTokenIdentifier.writeImpl:
	// byte 0 + Text owner + Text renewer + Text realUser + vLong issueDate +
	// vLong maxDate + vInt sequenceNumber + vInt masterKeyId.
	issueDate := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	maxDate := issueDate + 8*24*3600*1000 // ~8 days later

	data := &bytes.Buffer{}
	data.WriteByte(0x00) // version
	data.Write(vInt(9))
	data.WriteString("hdfsuser1") // owner
	data.Write(vInt(0))           // renewer (empty)
	data.Write(vInt(0))           // realUser (empty)
	data.Write(vInt(int(issueDate)))
	data.Write(vInt(int(maxDate)))
	data.Write(vInt(7)) // sequenceNumber
	data.Write(vInt(3)) // masterKeyId

	ident, err := ParseDelegationTokenIdentifier(data.Bytes())
	require.NoError(t, err)

	assert.Equal(t, "hdfsuser1", ident.Owner)
	assert.Equal(t, "", ident.Renewer)
	assert.Equal(t, "", ident.RealUser)
	assert.Equal(t, 7, ident.SequenceNumber)
	assert.Equal(t, 3, ident.MasterKeyId)
	assert.Equal(t, issueDate, ident.IssueDate)
	assert.Equal(t, maxDate, ident.MaxDate)

	lifetime := time.Duration(ident.MaxDate-ident.IssueDate) * time.Millisecond
	assert.Equal(t, 8*24*time.Hour, lifetime)
}

func TestTokenMaxDate(t *testing.T) {
	issueDate := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	maxDate := issueDate + 8*24*3600*1000

	data := &bytes.Buffer{}
	data.WriteByte(0x00)
	data.Write(vInt(0)) // owner
	data.Write(vInt(0)) // renewer
	data.Write(vInt(0)) // realUser
	data.Write(vInt(int(issueDate)))
	data.Write(vInt(int(maxDate)))
	data.Write(vInt(0))
	data.Write(vInt(0))

	token := &Token{Identifier: data.Bytes()}

	maxDateGot, err := token.MaxDate()
	require.NoError(t, err)
	assert.Equal(t, time.UnixMilli(maxDate), maxDateGot)
}

func TestParseDelegationTokenIdentifierErrors(t *testing.T) {
	// Bad version.
	_, err := ParseDelegationTokenIdentifier([]byte{0x09, 0x00})
	assert.Error(t, err)

	// Truncated.
	_, err = ParseDelegationTokenIdentifier([]byte{0x00, 0x03, 'a', 'b'})
	assert.Error(t, err)

	// Empty.
	_, err = ParseDelegationTokenIdentifier(nil)
	assert.Error(t, err)
}
