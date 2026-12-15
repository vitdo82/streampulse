// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInspectReportsUnknownKeys(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "streampulse.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
brokers: ["localhost:9093"]
kafka:
  tls:
    typo_key: true
alerts:
  - name: consumer-lag
    typo_field: y
    notify:
      - type: slack
        webhook_env: SLACK_WEBHOOK_URL
        bogus_key: z
`), 0o644))

	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.String("config", "", "")
	require.NoError(t, flags.Set("config", path))

	in := Inspect(flags)
	require.NoError(t, in.ParseErr)
	require.NoError(t, in.ValidationErr)
	assert.Equal(t, path, in.Path)
	assert.Equal(t, []string{
		"alerts[0].notify[0].bogus_key",
		"alerts[0].typo_field",
		"kafka.tls.typo_key",
	}, in.UnknownKeys)
}

func TestInspectValidConfigHasNoUnknownKeys(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "streampulse.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
brokers: ["localhost:9093"]
storage:
  type: sqlite
  sqlite:
    path: /tmp/state.db
alerts:
  - name: consumer-lag
    condition: "lag > 1000"
    notify:
      - type: slack
        webhook_env: SLACK_WEBHOOK_URL
      - type: email
        to: oncall@example.com
`), 0o644))

	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.String("config", "", "")
	require.NoError(t, flags.Set("config", path))

	in := Inspect(flags)
	require.NoError(t, in.ParseErr)
	require.NoError(t, in.ValidationErr)
	assert.Empty(t, in.UnknownKeys)
}

func TestInspectReportsParseError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "streampulse.yaml")
	require.NoError(t, os.WriteFile(path, []byte("brokers: [oops\n"), 0o644))

	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.String("config", "", "")
	require.NoError(t, flags.Set("config", path))

	in := Inspect(flags)
	require.Error(t, in.ParseErr)
	assert.Equal(t, path, in.Path)
}

func TestInspectDefaultsWithoutFile(t *testing.T) {
	in := Inspect(nil)
	require.NoError(t, in.ParseErr)
	require.NoError(t, in.ValidationErr)
	assert.Empty(t, in.UnknownKeys)
	assert.Equal(t, []string{"localhost:9093"}, in.Config.Brokers)
}
