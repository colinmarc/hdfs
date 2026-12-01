package security

import (
	"bytes"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

// buildTokenFile assembles a token storage file from parts, mirroring
// Credentials.writeTokenStorageToStream.
func buildTokenFile(format byte, tokens []byte, keys []byte) []byte {
	buf := &bytes.Buffer{}
	buf.Write(tokenStorageMagic)
	buf.WriteByte(format)
	buf.Write(tokens)
	buf.Write(keys)
	return buf.Bytes()
}

// textValue encodes a Text field: vInt length + raw bytes.
func textValue(s string) []byte {
	buf := &bytes.Buffer{}
	buf.Write(vInt(len(s)))
	buf.WriteString(s)
	return buf.Bytes()
}

// tokenValue encodes a Token field: vInt identifier, vInt password, kind,
// service.
func tokenValue(identifier, password []byte, kind, service string) []byte {
	buf := &bytes.Buffer{}
	buf.Write(vInt(len(identifier)))
	buf.Write(identifier)
	buf.Write(vInt(len(password)))
	buf.Write(password)
	buf.Write(textValue(kind))
	buf.Write(textValue(service))
	return buf.Bytes()
}

// vInt encodes a value per WritableUtils.writeVLong.
func vInt(i int) []byte {
	buf := &bytes.Buffer{}
	if i >= -112 && i <= 127 {
		buf.WriteByte(byte(i))
		return buf.Bytes()
	}

	length := -112
	val := int64(i)
	negative := false
	if val < 0 {
		val ^= -1
		length = -120
		negative = true
	}

	tmp := val
	for tmp != 0 {
		tmp >>= 8
		length--
	}

	buf.WriteByte(byte(length))
	if length < -120 {
		length = -(length + 120)
	} else {
		length = -(length + 112)
	}

	for ; length != 0; length-- {
		buf.WriteByte(byte((val >> (uint(length-1) * 8)) & 0xFF))
	}

	if negative {
		_ = negative
	}

	return buf.Bytes()
}

func TestParseCredentialsSingleToken(t *testing.T) {
	identifier := []byte("0123456789")
	password := []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04}

	tokens := &bytes.Buffer{}
	tokens.Write(vInt(1))
	tokens.Write(textValue("ha-hdfs:ns1"))
	tokens.Write(tokenValue(identifier, password, "HDFS_DELEGATION_TOKEN", "ha-hdfs:ns1"))

	keys := &bytes.Buffer{}
	keys.Write(vInt(0))

	data := buildTokenFile(tokenStorageFormatWritable, tokens.Bytes(), keys.Bytes())
	creds, err := ParseCredentials(data)
	if err != nil {
		t.Fatalf("ParseCredentials failed: %s", err)
	}

	if len(creds.Tokens) != 1 {
		t.Fatalf("expected 1 token, got %d", len(creds.Tokens))
	}

	token, ok := creds.Tokens["ha-hdfs:ns1"]
	if !ok {
		t.Fatalf("token with alias 'ha-hdfs:ns1' not found; aliases: %v", creds.Tokens)
	}

	if !bytes.Equal(token.Identifier, identifier) {
		t.Errorf("bad identifier: %q", token.Identifier)
	}

	if !bytes.Equal(token.Password, password) {
		t.Errorf("bad password: %x", token.Password)
	}

	if token.Kind != "HDFS_DELEGATION_TOKEN" {
		t.Errorf("bad kind: %s", token.Kind)
	}

	if token.Service != "ha-hdfs:ns1" {
		t.Errorf("bad service: %s", token.Service)
	}

	// GetToken should find it by kind.
	token, err = creds.GetToken("HDFS_DELEGATION_TOKEN")
	if err != nil {
		t.Fatalf("GetToken failed: %s", err)
	}

	if token.Service != "ha-hdfs:ns1" {
		t.Errorf("GetToken returned wrong token: %s", token.Service)
	}

	// No secret keys were included.
	if len(creds.SecretKeys) != 0 {
		t.Errorf("expected 0 secret keys, got %d", len(creds.SecretKeys))
	}
}

func TestParseCredentialsMultipleTokensAndKeys(t *testing.T) {
	identifier1 := []byte("id-1")
	identifier2 := []byte("id-2-longer-identifier")

	tokens := &bytes.Buffer{}
	tokens.Write(vInt(2))
	tokens.Write(textValue("nm-1"))
	tokens.Write(tokenValue(identifier1, []byte("pw1"), "HDFS_DELEGATION_TOKEN", "nn1.example.com:9000"))
	tokens.Write(textValue("nm-2"))
	tokens.Write(tokenValue(identifier2, []byte("pw2"), "MAPREDUCE_DELEGATION_TOKEN", "nn2.example.com:9000"))

	keys := &bytes.Buffer{}
	keys.Write(vInt(1))
	keys.Write(textValue("some-key"))
	keys.Write(vInt(4))
	keys.WriteString("abcd")

	data := buildTokenFile(tokenStorageFormatWritable, tokens.Bytes(), keys.Bytes())
	creds, err := ParseCredentials(data)
	if err != nil {
		t.Fatalf("ParseCredentials failed: %s", err)
	}

	if len(creds.Tokens) != 2 {
		t.Fatalf("expected 2 tokens, got %d", len(creds.Tokens))
	}

	if len(creds.SecretKeys) != 1 {
		t.Fatalf("expected 1 secret key, got %d", len(creds.SecretKeys))
	}

	if v, ok := creds.SecretKeys["some-key"]; !ok || string(v) != "abcd" {
		t.Errorf("bad secret key: %q", v)
	}

	// GetToken matches on kind; either token could be returned first, but only
	// HDFS_DELEGATION_TOKEN kinds exist here.
	token, err := creds.GetToken("HDFS_DELEGATION_TOKEN")
	if err != nil {
		t.Fatalf("GetToken failed: %s", err)
	}

	if token.Kind != "HDFS_DELEGATION_TOKEN" {
		t.Errorf("GetToken returned wrong kind: %s", token.Kind)
	}
}

func TestParseCredentialsLargeLengths(t *testing.T) {
	// An identifier of 200 bytes exercises a 2-byte vInt; a password of
	// 16384 bytes exercises a 3-byte vInt.
	identifier := bytes.Repeat([]byte{0xAA}, 200)
	password := bytes.Repeat([]byte{0x55}, 16384)

	tokens := &bytes.Buffer{}
	tokens.Write(vInt(1))
	tokens.Write(textValue("big"))
	tokens.Write(tokenValue(identifier, password, "HDFS_DELEGATION_TOKEN", "nn:9000"))

	data := buildTokenFile(tokenStorageFormatWritable, tokens.Bytes(), vInt(0))
	creds, err := ParseCredentials(data)
	if err != nil {
		t.Fatalf("ParseCredentials failed: %s", err)
	}

	token := creds.Tokens["big"]
	if token == nil {
		t.Fatalf("token not found")
	}

	if !bytes.Equal(token.Identifier, identifier) {
		t.Errorf("bad identifier (%d bytes)", len(token.Identifier))
	}

	if !bytes.Equal(token.Password, password) {
		t.Errorf("bad password (%d bytes)", len(token.Password))
	}
}

func TestReadVInt(t *testing.T) {
	// Test cases with known WritableUtils encodings, verified against the
	// reference implementation.
	cases := []struct {
		encoded string
		val     int
	}{
		{"00", 0},
		{"7f", 127},
		{"01", 1},
		{"ff", -1},         // -1 is in [-112, 127], single signed byte
		{"8fc8", 200},      // first byte -113, then 1 byte
		{"8e4000", 16384},  // first byte -114, then 2 bytes
		{"8770", -113},     // negative, one's complemented
		{"863fff", -16384}, // first byte -122, 2 bytes, complemented
	}

	for _, c := range cases {
		raw, err := hex.DecodeString(c.encoded)
		if err != nil {
			t.Fatalf("bad test case %q: %s", c.encoded, err)
		}

		r := &byteReader{data: raw}
		val, err := r.readVInt()
		if err != nil {
			t.Errorf("readVInt(%x) failed: %s", raw, err)
			continue
		}

		if val != c.val {
			t.Errorf("readVInt(%x) = %d, expected %d", raw, val, c.val)
		}
	}
}

func TestParseCredentialsErrors(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", []byte{}},
		{"too short", []byte("HDT")},
		{"bad magic", []byte("XXXX\x00")},
		{"bad format", buildTokenFile(0x42, nil, nil)},
		{"protobuf format", buildTokenFile(tokenStorageFormatProtobuf, nil, nil)},
		{"truncated", buildTokenFile(tokenStorageFormatWritable, []byte{0x01}, nil)},
		{"negative token count", buildTokenFile(tokenStorageFormatWritable, []byte{0xff}, nil)},
	}

	for _, c := range cases {
		_, err := ParseCredentials(c.data)
		if err == nil {
			t.Errorf("%s: expected error, got none", c.name)
		}
	}
}

func TestLoadCredentialsFile(t *testing.T) {
	identifier := []byte("0123456789")

	tokens := &bytes.Buffer{}
	tokens.Write(vInt(1))
	tokens.Write(textValue("nn"))
	tokens.Write(tokenValue(identifier, []byte("secret"), "HDFS_DELEGATION_TOKEN", "nn:9000"))

	data := buildTokenFile(tokenStorageFormatWritable, tokens.Bytes(), vInt(0))
	path := filepath.Join(t.TempDir(), "tokens")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("writing fixture: %s", err)
	}

	creds, err := LoadCredentialsFile(path)
	if err != nil {
		t.Fatalf("LoadCredentialsFile failed: %s", err)
	}

	if len(creds.Tokens) != 1 {
		t.Fatalf("expected 1 token, got %d", len(creds.Tokens))
	}

	// Missing file.
	_, err = LoadCredentialsFile(filepath.Join(t.TempDir(), "missing"))
	if err == nil {
		t.Errorf("expected error for missing file, got none")
	}
}
