package rpc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveConnectionWithoutAddresses(t *testing.T) {
	c := &NamenodeConnection{}

	err := c.resolveConnection()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "%!s")
	assert.NotContains(t, err.Error(), "<nil>")
}
