package rpc

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

type fakeHostResolver struct {
	ptr    map[string][]string
	fwd    map[string][]string
	ptrErr error
	fwdErr error
	calls  int
}

func (f *fakeHostResolver) LookupAddr(addr string) ([]string, error) {
	f.calls++
	if f.ptrErr != nil {
		return nil, f.ptrErr
	}
	return f.ptr[addr], nil
}

func (f *fakeHostResolver) LookupHost(host string) ([]string, error) {
	f.calls++
	if f.fwdErr != nil {
		return nil, f.fwdErr
	}
	return f.fwd[host], nil
}

func TestResolveSPNHost(t *testing.T) {
	tests := []struct {
		name      string
		host      string
		resolver  *fakeHostResolver
		want      string
		wantCalls int
	}{
		{
			name:      "configured hostname is trusted without DNS",
			host:      "nn1.example.com",
			resolver:  &fakeHostResolver{},
			want:      "nn1.example.com",
			wantCalls: 0,
		},
		{
			name: "IP with forward-confirmed PTR",
			host: "10.0.0.1",
			resolver: &fakeHostResolver{
				ptr: map[string][]string{"10.0.0.1": {"nn1.example.com."}},
				fwd: map[string][]string{"nn1.example.com": {"10.0.0.1"}},
			},
			want:      "nn1.example.com",
			wantCalls: 2,
		},
		{
			name: "PTR name with multiple A records is accepted (regression)",
			host: "10.0.0.1",
			resolver: &fakeHostResolver{
				ptr: map[string][]string{"10.0.0.1": {"nn1.example.com."}},
				fwd: map[string][]string{"nn1.example.com": {"10.0.0.1", "10.0.0.2"}},
			},
			want:      "nn1.example.com",
			wantCalls: 2,
		},
		{
			name: "IPv6 textual forms are normalized",
			host: "::1",
			resolver: &fakeHostResolver{
				ptr: map[string][]string{"::1": {"nn1.example.com."}},
				fwd: map[string][]string{"nn1.example.com": {"0:0:0:0:0:0:0:1"}},
			},
			want:      "nn1.example.com",
			wantCalls: 2,
		},
		{
			name: "PTR without forward confirmation is rejected",
			host: "10.0.0.1",
			resolver: &fakeHostResolver{
				ptr: map[string][]string{"10.0.0.1": {"bogus.example.com."}},
				fwd: map[string][]string{"bogus.example.com": {"10.0.0.9"}},
			},
			want:      "10.0.0.1",
			wantCalls: 2,
		},
		{
			name: "skips invalid PTR and uses the valid one",
			host: "10.0.0.1",
			resolver: &fakeHostResolver{
				ptr: map[string][]string{"10.0.0.1": {"bogus.example.com.", "nn1.example.com."}},
				fwd: map[string][]string{
					"bogus.example.com": {"10.0.0.9"},
					"nn1.example.com":   {"10.0.0.1"},
				},
			},
			want:      "nn1.example.com",
			wantCalls: 3,
		},
		{
			name:      "reverse lookup error falls back to IP",
			host:      "10.0.0.1",
			resolver:  &fakeHostResolver{ptrErr: errors.New("dns failure")},
			want:      "10.0.0.1",
			wantCalls: 1,
		},
		{
			name: "forward lookup error falls back to IP",
			host: "10.0.0.1",
			resolver: &fakeHostResolver{
				ptr:    map[string][]string{"10.0.0.1": {"nn1.example.com."}},
				fwdErr: errors.New("dns failure"),
			},
			want:      "10.0.0.1",
			wantCalls: 2,
		},
		{
			name:      "no PTR record falls back to IP",
			host:      "10.0.0.1",
			resolver:  &fakeHostResolver{},
			want:      "10.0.0.1",
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, resolveSPNHost(tt.host, tt.resolver))
			assert.Equal(t, tt.wantCalls, tt.resolver.calls)
		})
	}
}

func TestSPNHostSkipsDNSWithoutHostWildcard(t *testing.T) {
	previous := defaultHostResolver
	defer func() { defaultHostResolver = previous }()

	resolver := &fakeHostResolver{}
	defaultHostResolver = resolver

	c := &NamenodeConnection{
		host:                         &namenodeHost{address: "10.0.0.1:8020"},
		kerberosServicePrincipleName: "nn/nn1.example.com@EXAMPLE.COM",
	}
	assert.Equal(t, "10.0.0.1", c.spnHost())
	assert.Equal(t, 0, resolver.calls)

	c.kerberosServicePrincipleName = "nn/_HOST@EXAMPLE.COM"
	assert.Equal(t, "10.0.0.1", c.spnHost())
	assert.Equal(t, 1, resolver.calls)
}
