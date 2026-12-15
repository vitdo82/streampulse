// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package doctor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pulsedev/streampulse/internal/config"
	"github.com/pulsedev/streampulse/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testConfig() *config.Config {
	cfg := config.DefaultConfig()
	cfg.Brokers = []string{"127.0.0.1:1"}
	cfg.Prometheus.Listen = "127.0.0.1:0"
	cfg.Storage.SQLite.Path = filepath.Join(os.TempDir(), "streampulse-doctor-test.db")
	return cfg
}

func TestCheckConfig(t *testing.T) {
	cfg := testConfig()
	r := newRunner(Input{Config: cfg}, Options{})
	res := r.checkConfig()
	assert.Equal(t, Pass, res.Status)

	r = newRunner(Input{Config: cfg, UnknownKeys: []string{"kafka.tls.typo"}}, Options{})
	res = r.checkConfig()
	assert.Equal(t, Fail, res.Status)
	assert.Contains(t, res.Message, "kafka.tls.typo")
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)
}

func TestCheckSecretsUsesEnvPresenceOnly(t *testing.T) {
	cfg := testConfig()
	cfg.Kafka.SASL.Mechanism = "plain"
	cfg.Kafka.SASL.Username = "user"
	cfg.Kafka.SASL.PasswordEnv = "STREAMPULSE_SASL_PASSWORD"

	t.Setenv("STREAMPULSE_SASL_PASSWORD", "super-secret-value")
	r := newRunner(Input{Config: cfg}, Options{})
	res := r.checkSecrets()
	assert.Equal(t, Pass, res.Status)
	assert.NotContains(t, res.Message, "super-secret-value")

	t.Setenv("STREAMPULSE_SASL_PASSWORD", "")
	res = r.checkSecrets()
	assert.Equal(t, Fail, res.Status)
	assert.Contains(t, res.Message, "STREAMPULSE_SASL_PASSWORD")
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)
}

func TestCheckBrokerTCPReachability(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	cfg := testConfig()
	cfg.Brokers = []string{ln.Addr().String()}
	r := newRunner(Input{Config: cfg}, Options{Timeout: 500 * time.Millisecond})
	assert.Equal(t, Pass, r.checkBrokerTCP(context.Background()).Status)

	cfg.Brokers = []string{"127.0.0.1:1"}
	r = newRunner(Input{Config: cfg}, Options{Timeout: 200 * time.Millisecond})
	res := r.checkBrokerTCP(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)
}

func TestCheckTLS(t *testing.T) {
	cfg := testConfig()
	r := newRunner(Input{Config: cfg}, Options{Timeout: 500 * time.Millisecond})
	assert.Equal(t, Pass, r.checkTLS(context.Background()).Status)

	cfg.Kafka.TLS.Enabled = true
	cfg.Kafka.TLS.CAFile = filepath.Join(t.TempDir(), "missing-ca.pem")
	res := r.checkTLS(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	cfg = testConfig()
	cfg.Brokers = []string{srv.Listener.Addr().String()}
	cfg.Kafka.TLS.Enabled = true
	cfg.Kafka.TLS.InsecureSkipVerify = true
	r = newRunner(Input{Config: cfg}, Options{Timeout: time.Second})
	assert.Equal(t, Warn, r.checkTLS(context.Background()).Status)
}

func TestCheckSASLDisabledAndMissingPassword(t *testing.T) {
	cfg := testConfig()
	r := newRunner(Input{Config: cfg}, Options{Timeout: 200 * time.Millisecond})
	assert.Equal(t, Pass, r.checkSASL(context.Background()).Status)

	cfg.Kafka.SASL.Mechanism = "plain"
	cfg.Kafka.SASL.Username = "user"
	cfg.Kafka.SASL.PasswordEnv = "DOCTOR_MISSING_PASSWORD"
	t.Setenv("DOCTOR_MISSING_PASSWORD", "")
	r = newRunner(Input{Config: cfg}, Options{Timeout: 200 * time.Millisecond})
	res := r.checkSASL(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.Contains(t, res.Message, "DOCTOR_MISSING_PASSWORD")
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)
}

func TestCheckStorage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.db")
	store, err := storage.NewSQLiteStore(path)
	require.NoError(t, err)
	require.NoError(t, store.Close())

	cfg := testConfig()
	cfg.Storage.SQLite.Path = path
	r := newRunner(Input{Config: cfg}, Options{})
	assert.Equal(t, Pass, r.checkStorage(context.Background()).Status)

	bad := filepath.Join(dir, "corrupt.db")
	require.NoError(t, os.WriteFile(bad, []byte("not a sqlite database"), 0o644))
	cfg.Storage.SQLite.Path = bad
	res := r.checkStorage(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)

	notDir := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(notDir, []byte("x"), 0o644))
	cfg.Storage.SQLite.Path = filepath.Join(notDir, "state.db")
	res = r.checkStorage(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
}

func TestCheckDiskFree(t *testing.T) {
	cfg := testConfig()
	cfg.Storage.SQLite.Path = filepath.Join(t.TempDir(), "state.db")

	const gib = uint64(1 << 30)
	r := newRunner(Input{Config: cfg}, Options{
		Statfs: func(string) (uint64, uint64, error) { return 100 * gib, 200 * gib, nil },
	})
	assert.Equal(t, Pass, r.checkDisk().Status)

	r = newRunner(Input{Config: cfg}, Options{
		Statfs: func(string) (uint64, uint64, error) { return 1, 200 * gib, nil },
	})
	res := r.checkDisk()
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)
}

func TestCheckClockSkew(t *testing.T) {
	cfg := testConfig()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	r := newRunner(Input{Config: cfg}, Options{
		Now:        func() time.Time { return now },
		BrokerTime: func(context.Context, *config.Config, []string) (time.Time, error) { return now.Add(-time.Second), nil },
	})
	assert.Equal(t, Pass, r.checkClock(context.Background()).Status)

	r = newRunner(Input{Config: cfg}, Options{
		Now: func() time.Time { return now },
		BrokerTime: func(context.Context, *config.Config, []string) (time.Time, error) {
			return now.Add(-10 * time.Minute), nil
		},
	})
	res := r.checkClock(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)

	r = newRunner(Input{Config: cfg}, Options{
		Now: func() time.Time { return now },
		BrokerTime: func(context.Context, *config.Config, []string) (time.Time, error) {
			return time.Time{}, errors.New("no messages")
		},
	})
	assert.Equal(t, Warn, r.checkClock(context.Background()).Status)
}

func TestCheckAlertChannelsDryRunSendsNothing(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.Alerts = []config.AlertRule{{
		Name: "consumer-lag",
		Notify: []config.AlertChannel{{
			Type:    "slack",
			Webhook: srv.URL,
		}},
	}}
	r := newRunner(Input{Config: cfg}, Options{})
	res := r.checkAlertChannels()
	assert.Equal(t, Pass, res.Status)
	assert.Zero(t, hits.Load(), "dry-run must not send a message")

	t.Setenv("SLACK_WEBHOOK_URL", "")
	cfg.Alerts[0].Notify = []config.AlertChannel{{Type: "slack", WebhookEnv: "SLACK_WEBHOOK_URL"}}
	res = r.checkAlertChannels()
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)

	cfg.Alerts[0].Notify = []config.AlertChannel{{Type: "carrier-pigeon"}}
	res = r.checkAlertChannels()
	assert.Equal(t, Fail, res.Status)
}

func TestCheckPrometheusBind(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	cfg := testConfig()
	cfg.Prometheus.Listen = ln.Addr().String()
	r := newRunner(Input{Config: cfg}, Options{})
	res := r.checkPrometheusBind()
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)

	cfg.Prometheus.Listen = "127.0.0.1:0"
	assert.Equal(t, Pass, r.checkPrometheusBind().Status)
}

func TestCheckHandshakeUnreachableFails(t *testing.T) {
	cfg := testConfig()
	cfg.Brokers = []string{"127.0.0.1:1"}
	r := newRunner(Input{Config: cfg}, Options{Timeout: 200 * time.Millisecond})
	res := r.checkHandshake(context.Background())
	assert.Equal(t, Fail, res.Status)
	assert.NotEmpty(t, res.Remediation)
	assert.NotEmpty(t, res.Docs)
}

func TestReportJSONStableAndExitCode(t *testing.T) {
	results := []Result{
		{Name: "one", Status: Pass, Message: "ok"},
		{Name: "two", Status: Fail, Message: "bad", Remediation: "fix it", Docs: "docs/design/configuration.md#failure-modes"},
	}
	rep := NewReport(results)
	assert.Equal(t, Fail, rep.Verdict)
	assert.Equal(t, 1, rep.ExitCode)

	var a, b bytes.Buffer
	require.NoError(t, FormatJSON(&a, rep))
	require.NoError(t, FormatJSON(&b, rep))
	assert.Equal(t, a.String(), b.String())

	var decoded Report
	require.NoError(t, json.Unmarshal(a.Bytes(), &decoded))
	require.Len(t, decoded.Checks, 2)
	assert.Equal(t, "fix it", decoded.Checks[1].Remediation)
	assert.Equal(t, 1, decoded.ExitCode)

	text := bytes.Buffer{}
	FormatText(&text, rep)
	assert.Contains(t, text.String(), "remediation: fix it")
	assert.Contains(t, text.String(), "docs/design/configuration.md#failure-modes")
	assert.Contains(t, text.String(), "verdict: FAIL")
}

func TestRunNeverPrintsPasswordEnvValue(t *testing.T) {
	const secret = "doctor-super-secret-password-value"
	t.Setenv("STREAMPULSE_SASL_PASSWORD", secret)

	cfg := testConfig()
	cfg.Kafka.SASL.Mechanism = "plain"
	cfg.Kafka.SASL.Username = "user"
	cfg.Kafka.SASL.PasswordEnv = "STREAMPULSE_SASL_PASSWORD"
	cfg.Storage.SQLite.Path = filepath.Join(t.TempDir(), "state.db")

	rep := Run(context.Background(), Input{Config: cfg}, Options{
		Timeout: 200 * time.Millisecond,
		Statfs:  func(string) (uint64, uint64, error) { return 100 << 30, 200 << 30, nil },
	})

	var out bytes.Buffer
	require.NoError(t, FormatJSON(&out, rep))
	assert.NotContains(t, out.String(), secret)
	out.Reset()
	FormatText(&out, rep)
	assert.NotContains(t, out.String(), secret)
	// Ensure the secret-bearing environment was actually configured.
	assert.NotEmpty(t, os.Getenv("STREAMPULSE_SASL_PASSWORD"))
}
