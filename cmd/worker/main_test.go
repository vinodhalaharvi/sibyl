package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
)

// isolateTemporalEnv clears all TEMPORAL_* environment variables for the
// duration of t and points TEMPORAL_CONFIG_FILE at an absent path so a
// developer's local ~/.config/temporalio/temporal.toml cannot affect tests.
func isolateTemporalEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "TEMPORAL_") {
			key, _, _ := strings.Cut(kv, "=")
			t.Setenv(key, "")
			require.NoError(t, os.Unsetenv(key))
		}
	}
	t.Setenv("TEMPORAL_CONFIG_FILE", filepath.Join(t.TempDir(), "absent.toml"))
}

func TestClientOptions_DefaultsToLocalhost7233AndDefaultNamespace(t *testing.T) {
	isolateTemporalEnv(t)

	opts := clientOptions()
	require.Empty(t, opts.HostPort, "empty HostPort lets client.Dial fall back to client.DefaultHostPort")
	require.Empty(t, opts.Namespace, "empty Namespace lets client.Dial fall back to client.DefaultNamespace")
	require.Equal(t, "localhost:7233", client.DefaultHostPort)
	require.Equal(t, "default", client.DefaultNamespace)
	require.Nil(t, opts.Credentials)
	require.Nil(t, opts.ConnectionOptions.TLS)
	require.False(t, opts.ConnectionOptions.TLSDisabled)

	c, err := client.NewLazyClient(opts)
	require.NoError(t, err)
	c.Close()
}

func TestClientOptions_LoadsAddressNamespaceAPIKeyAndTLS(t *testing.T) {
	isolateTemporalEnv(t)
	t.Setenv("TEMPORAL_ADDRESS", "remote.example.com:443")
	t.Setenv("TEMPORAL_NAMESPACE", "sibyl-staging")
	t.Setenv("TEMPORAL_API_KEY", "test-api-key")
	t.Setenv("TEMPORAL_TLS", "true")

	opts := clientOptions()
	require.Equal(t, "remote.example.com:443", opts.HostPort)
	require.Equal(t, "sibyl-staging", opts.Namespace)
	require.NotNil(t, opts.Credentials)
	require.NotNil(t, opts.ConnectionOptions.TLS)
	require.False(t, opts.ConnectionOptions.TLSDisabled)

	c, err := client.NewLazyClient(opts)
	require.NoError(t, err)
	c.Close()
}

func TestClientOptions_TLSFalseOverridesAPIKeyImplicitTLS(t *testing.T) {
	isolateTemporalEnv(t)
	t.Setenv("TEMPORAL_ADDRESS", "localhost:7233")
	t.Setenv("TEMPORAL_NAMESPACE", "custom-ns")
	t.Setenv("TEMPORAL_API_KEY", "local-dev-key")
	t.Setenv("TEMPORAL_TLS", "false")

	opts := clientOptions()
	require.Equal(t, "localhost:7233", opts.HostPort)
	require.Equal(t, "custom-ns", opts.Namespace)
	require.NotNil(t, opts.Credentials)
	require.Nil(t, opts.ConnectionOptions.TLS)
	require.True(t, opts.ConnectionOptions.TLSDisabled)
}
