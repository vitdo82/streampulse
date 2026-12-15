// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/pulsedev/streampulse/internal/doctor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoctorCommandRegistered(t *testing.T) {
	root := NewRootCommand("test")
	cmd, _, err := root.Find([]string{"doctor"})
	require.NoError(t, err)
	require.Equal(t, "doctor", cmd.Name())
	assert.NotNil(t, cmd.Flags().Lookup("json"))
}

func TestDoctorJSONFailureExitCodeAndNoSecrets(t *testing.T) {
	const secret = "cli-super-secret-password-value"
	t.Setenv("STREAMPULSE_SASL_PASSWORD", secret)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "streampulse.yaml")
	statePath := filepath.Join(dir, "state.db")
	require.NoError(t, os.WriteFile(cfgPath, []byte(fmt.Sprintf(`
brokers: ["127.0.0.1:1"]
storage:
  type: sqlite
  sqlite:
    path: %s
kafka:
  sasl:
    mechanism: plain
    username: user
    password_env: STREAMPULSE_SASL_PASSWORD
prometheus:
  listen: "127.0.0.1:0"
`, statePath)), 0o644))

	oldExit := doctorExit
	var exitCode int
	doctorExit = func(code int) { exitCode = code }
	defer func() { doctorExit = oldExit }()

	var buf bytes.Buffer
	root := NewRootCommand("test")
	root.SetOut(&buf)
	root.SetErr(&buf)
	root.SetArgs([]string{"--config", cfgPath, "doctor", "--json"})
	require.NoError(t, root.Execute())

	assert.NotZero(t, exitCode)
	var rep doctor.Report
	require.NoError(t, json.Unmarshal(buf.Bytes(), &rep))
	require.NotEmpty(t, rep.Checks)
	assert.Equal(t, doctor.Fail, rep.Verdict)
	assert.Equal(t, 1, rep.ExitCode)
	assert.NotContains(t, buf.String(), secret)
	for _, res := range rep.Checks {
		if res.Status != doctor.Pass {
			assert.NotEmpty(t, res.Remediation, res.Name)
			assert.NotEmpty(t, res.Docs, res.Name)
		}
	}
}
