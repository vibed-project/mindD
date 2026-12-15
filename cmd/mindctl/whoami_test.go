package main

import (
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/testenv"
)

func TestWhoAmICommand(t *testing.T) {
	srv := testenv.New(t)
	tok := srv.Token(auth.Scope{
		Tenant: "acme", Agent: "drone", NamespacePattern: []string{"kv/*", "lease/*"},
		AllowedOps: []string{"kv.get"}, KeyPrefixes: auth.KeyPrefixes{"*": {"run/42/"}},
	})

	r, w, err := os.Pipe()
	require.NoError(t, err)
	stdout := os.Stdout
	os.Stdout = w
	t.Cleanup(func() { os.Stdout = stdout })
	code := cmdWhoAmI([]string{"--addr", srv.Addr, "--token", tok})
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)

	assert.Zero(t, code)
	for _, want := range []string{
		"tenant             acme\n",
		"subject            drone\n",
		"namespaces         kv/*, lease/*\n",
		"key prefixes       * = run/42/\n",
		"tenant isolation   false\n",
		"server enforces    key_prefixes\n",
	} {
		assert.Contains(t, string(out), want)
	}
}
