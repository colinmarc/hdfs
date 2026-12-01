package security

import (
	"strconv"
	"time"
)

// DelegationTokenIdentifier is the equivalent of
// org.apache.hadoop.security.token.delegation.AbstractDelegationTokenIdentifier,
// the payload carried inside a delegation token's identifier field. The
// serialized format (all Hadoop versions) is:
//
//	byte 0        version (must be 0)
//	Text owner
//	Text renewer
//	Text realUser
//	vLong issueDate  milliseconds since epoch
//	vLong maxDate    milliseconds since epoch
//	vInt sequenceNumber
//	vInt masterKeyId
type DelegationTokenIdentifier struct {
	Owner          string
	Renewer        string
	RealUser       string
	IssueDate      int64 // milliseconds since epoch
	MaxDate        int64 // milliseconds since epoch
	SequenceNumber int
	MasterKeyId    int
}

// delegationTokenIdentifierVersion is the version byte written by
// AbstractDelegationTokenIdentifier.writeImpl.
const delegationTokenIdentifierVersion = 0

// ParseDelegationTokenIdentifier parses the identifier of a delegation token
// (e.g. HDFS_DELEGATION_TOKEN), which is useful for determining the token
// owner and its expiry (MaxDate).
func ParseDelegationTokenIdentifier(data []byte) (*DelegationTokenIdentifier, error) {
	r := &byteReader{data: data}

	version, err := r.readByte()
	if err != nil {
		return nil, err
	}

	if version != delegationTokenIdentifierVersion {
		return nil, unexpectedVersionError(version)
	}

	ident := &DelegationTokenIdentifier{}

	owner, err := r.readText()
	if err != nil {
		return nil, err
	}
	ident.Owner = owner

	renewer, err := r.readText()
	if err != nil {
		return nil, err
	}
	ident.Renewer = renewer

	realUser, err := r.readText()
	if err != nil {
		return nil, err
	}
	ident.RealUser = realUser

	issueDate, err := r.readVInt()
	if err != nil {
		return nil, err
	}
	ident.IssueDate = int64(issueDate)

	maxDate, err := r.readVInt()
	if err != nil {
		return nil, err
	}
	ident.MaxDate = int64(maxDate)

	seq, err := r.readVInt()
	if err != nil {
		return nil, err
	}
	ident.SequenceNumber = seq

	masterKeyId, err := r.readVInt()
	if err != nil {
		return nil, err
	}
	ident.MasterKeyId = masterKeyId

	return ident, nil
}

func unexpectedVersionError(version byte) error {
	return &badVersionError{version: version}
}

// badVersionError is returned when a token identifier carries an unexpected
// version byte.
type badVersionError struct {
	version byte
}

func (e *badVersionError) Error() string {
	return "unknown version of delegation token identifier: " +
		strconv.Itoa(int(e.version))
}

// MaxDate returns the expiry time of the delegation token carried by this
// Token, if its identifier can be parsed. This works for any token kind
// derived from AbstractDelegationTokenIdentifier (e.g.
// HDFS_DELEGATION_TOKEN).
func (t *Token) MaxDate() (time.Time, error) {
	ident, err := ParseDelegationTokenIdentifier(t.Identifier)
	if err != nil {
		return time.Time{}, err
	}

	return time.UnixMilli(ident.MaxDate), nil
}
