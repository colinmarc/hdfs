// Package security implements parsing of Hadoop security-related structures
// that are not covered by the protobuf definitions, most notably the
// Credentials token storage file used by HADOOP_TOKEN_FILE_LOCATION.
//
// The file format (as written by
// org.apache.hadoop.security.Credentials.writeTokenStorageToStream, common to
// Hadoop 2.x and 3.x) is:
//
//	"HDTS"              4-byte magic string
//	format byte         0x00 = writable serialization, 0x01 = protobuf
//	vInt token count
//	for each token:
//	    Text alias          vInt length + UTF-8 bytes
//	    vInt identifier length + identifier bytes
//	    vInt password length + password bytes
//	    Text kind           e.g. "HDFS_DELEGATION_TOKEN"
//	    Text service        e.g. "ha-hdfs:ns1" or "namenode:9000"
//	vInt secret key count
//	for each secret key:
//	    Text alias          vInt length + UTF-8 bytes
//	    vInt value length + value bytes
//
// The vInt encoding is Hadoop's WritableUtils variable-length integer, which
// differs from protobuf's varint.
package security

import (
	"bytes"
	"fmt"
	"os"
)

// tokenStorageMagic is the "HDTS" header found in all Hadoop token storage
// files (Hadoop 2.x and 3.x alike).
var tokenStorageMagic = []byte("HDTS")

const (
	tokenStorageFormatWritable = 0x00
	tokenStorageFormatProtobuf = 0x01
)

// Token is the equivalent of org.apache.hadoop.security.token.Token. The
// identifier and password are opaque to the client; they are used directly
// (as the SASL DIGEST-MD5 authID and password) when authenticating against
// the namenode and datanodes.
type Token struct {
	Identifier []byte
	Password   []byte
	// Kind is the token type, e.g. "HDFS_DELEGATION_TOKEN".
	Kind string
	// Service is the service the token is valid for, e.g. "ha-hdfs:ns1" or
	// "namenode.example.com:9000".
	Service string
}

// Credentials is the equivalent of org.apache.hadoop.security.Credentials,
// as parsed from a token storage file.
type Credentials struct {
	Tokens     map[string]*Token
	SecretKeys map[string][]byte
}

// GetToken returns the token of the given kind (e.g.
// "HDFS_DELEGATION_TOKEN"), if present. If multiple tokens of the same kind
// exist, one of them is returned (aliases are unordered).
func (c *Credentials) GetToken(kind string) (*Token, error) {
	for _, token := range c.Tokens {
		if token.Kind == kind {
			return token, nil
		}
	}

	return nil, fmt.Errorf("no token of kind %s found", kind)
}

// LoadCredentialsFile reads and parses a Hadoop token storage file, as
// referenced by the HADOOP_TOKEN_FILE_LOCATION environment variable.
func LoadCredentialsFile(filename string) (*Credentials, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	creds, err := ParseCredentials(data)
	if err != nil {
		return nil, fmt.Errorf("parsing %s: %s", filename, err)
	}

	return creds, nil
}

// ParseCredentials parses the writable serialization of
// org.apache.hadoop.security.Credentials, as found in token storage files.
func ParseCredentials(data []byte) (*Credentials, error) {
	if len(data) < len(tokenStorageMagic)+1 {
		return nil, fmt.Errorf("token storage file too short (%d bytes)", len(data))
	}

	if !bytes.Equal(data[:len(tokenStorageMagic)], tokenStorageMagic) {
		return nil, fmt.Errorf("bad magic in token storage file: %q", data[:4])
	}

	format := data[len(tokenStorageMagic)]
	switch format {
	case tokenStorageFormatWritable:
	case tokenStorageFormatProtobuf:
		return nil, fmt.Errorf("protobuf token storage format is not supported")
	default:
		return nil, fmt.Errorf("unknown token storage format: %#x", format)
	}

	r := &byteReader{data: data[len(tokenStorageMagic)+1:]}
	creds := &Credentials{
		Tokens:     make(map[string]*Token),
		SecretKeys: make(map[string][]byte),
	}

	tokenCount, err := r.readVInt()
	if err != nil {
		return nil, err
	}

	if tokenCount < 0 || tokenCount > maxEntries {
		return nil, fmt.Errorf("invalid token count: %d", tokenCount)
	}

	for i := 0; i < int(tokenCount); i++ {
		alias, err := r.readText()
		if err != nil {
			return nil, err
		}

		token, err := r.readToken()
		if err != nil {
			return nil, err
		}

		creds.Tokens[alias] = token
	}

	keyCount, err := r.readVInt()
	if err != nil {
		return nil, err
	}

	if keyCount < 0 || keyCount > maxEntries {
		return nil, fmt.Errorf("invalid secret key count: %d", keyCount)
	}

	for i := 0; i < int(keyCount); i++ {
		alias, err := r.readText()
		if err != nil {
			return nil, err
		}

		key, err := r.readBytes()
		if err != nil {
			return nil, err
		}

		creds.SecretKeys[alias] = key
	}

	return creds, nil
}

// maxEntries guards against absurd counts in corrupt files.
const maxEntries = 1 << 20

// byteReader reads primitive values from a buffer in the Hadoop Writable
// serialization format.
type byteReader struct {
	data []byte
	pos  int
}

func (r *byteReader) readN(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.data) {
		return nil, fmt.Errorf("unexpected end of token storage file (wanted %d bytes)", n)
	}

	b := r.data[r.pos : r.pos+n]
	r.pos += n
	return b, nil
}

func (r *byteReader) readByte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, fmt.Errorf("unexpected end of token storage file")
	}

	b := r.data[r.pos]
	r.pos++
	return b, nil
}

// readBytes reads a length-prefixed byte string: a vInt length followed by
// that many bytes.
func (r *byteReader) readBytes() ([]byte, error) {
	n, err := r.readVInt()
	if err != nil {
		return nil, err
	}

	if n < 0 {
		return nil, fmt.Errorf("negative byte string length: %d", n)
	}

	return r.readN(n)
}

// readVInt reads a variable-length integer in the format of
// org.apache.hadoop.io.WritableUtils.readVLong. Values in [-112, 127] are
// stored in a single byte; otherwise the first byte is negative and encodes
// the number of following bytes, with negative values one's-complemented.
func (r *byteReader) readVInt() (int, error) {
	first, err := r.readByte()
	if err != nil {
		return 0, err
	}

	// decodeVIntSize: how many bytes the value occupies, including the first.
	var length int
	firstSigned := int8(first)
	switch {
	case firstSigned >= -112:
		return int(firstSigned), nil
	case firstSigned < -120:
		length = -119 - int(firstSigned)
	default:
		length = -111 - int(firstSigned)
	}

	if length <= 1 || length > 9 {
		return 0, fmt.Errorf("invalid vInt length byte: %#x", first)
	}

	var i uint64
	for n := 0; n < length-1; n++ {
		b, err := r.readByte()
		if err != nil {
			return 0, err
		}

		i = i << 8
		i = i | uint64(b)
	}

	// isNegativeVInt: for multi-byte values, negative iff firstByte < -120.
	if firstSigned < -120 {
		return int(int64(i) ^ -1), nil
	}

	return int(i), nil
}

// readText reads a string in the format of org.apache.hadoop.io.Text: a
// vInt length followed by UTF-8 bytes.
func (r *byteReader) readText() (string, error) {
	n, err := r.readVInt()
	if err != nil {
		return "", err
	}

	if n < 0 {
		return "", fmt.Errorf("negative string length: %d", n)
	}

	b, err := r.readN(n)
	if err != nil {
		return "", err
	}

	return string(b), nil
}

func (r *byteReader) readToken() (*Token, error) {
	identifier, err := r.readBytes()
	if err != nil {
		return nil, err
	}

	password, err := r.readBytes()
	if err != nil {
		return nil, err
	}

	kind, err := r.readText()
	if err != nil {
		return nil, err
	}

	service, err := r.readText()
	if err != nil {
		return nil, err
	}

	return &Token{
		Identifier: identifier,
		Password:   password,
		Kind:       kind,
		Service:    service,
	}, nil
}
