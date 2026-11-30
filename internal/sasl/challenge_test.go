package sasl

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSortQops(t *testing.T) {
	allQops := Qops{QopAuthentication, QopIntegrity, QopPrivacy}
	sort.Sort(allQops)
	assert.Equal(t, Qops{QopPrivacy, QopIntegrity, QopAuthentication}, allQops)

	includeInvalidQops := Qops{QopAuthentication, QopPrivacy, "invalid"}
	sort.Sort(includeInvalidQops)
	assert.Equal(t, Qops{QopPrivacy, QopAuthentication, "invalid"}, includeInvalidQops)
}

func TestParseChallengeUnquotedValues(t *testing.T) {
	challenge := `realm="default",nonce="PRSgpPeWxBni29ebyK0nOaBnyJgmdmUSjH+mcayz",qop="auth",charset=utf-8,algorithm=md5-sess`

	ch, err := ParseChallenge([]byte(challenge))
	if err != nil {
		t.Fatal(err)
	}

	assert.Equal(t, "default", ch.Realm)
	assert.Equal(t, "PRSgpPeWxBni29ebyK0nOaBnyJgmdmUSjH+mcayz", ch.Nonce)
	assert.Equal(t, Qops{QopAuthentication}, ch.Qop)
	assert.Equal(t, "utf-8", ch.Charset)
	assert.Equal(t, "md5-sess", ch.Algorithm)
}
