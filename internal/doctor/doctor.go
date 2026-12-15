// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

// Package doctor implements preflight diagnostics for StreamPulse
// installations: each check reports PASS/FAIL/WARN, with a remediation and
// documentation anchor for problems.
package doctor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/pulsedev/streampulse/internal/config"
)

// Status is the outcome of one diagnostic check.
type Status string

const (
	Pass Status = "PASS"
	Fail Status = "FAIL"
	Warn Status = "WARN"
)

// Result is one diagnostic check result. Fields are always present in JSON so
// consumers get a stable schema.
type Result struct {
	Name        string `json:"name"`
	Status      Status `json:"status"`
	Message     string `json:"message"`
	Remediation string `json:"remediation"`
	Docs        string `json:"docs"`
}

// Report is the complete doctor result.
type Report struct {
	Checks   []Result `json:"checks"`
	Verdict  Status   `json:"verdict"`
	ExitCode int      `json:"exit_code"`
}

// Input carries config loading diagnostics into the doctor run.
type Input struct {
	Config              *config.Config
	Path                string
	UnknownKeys         []string
	ConfigParseErr      error
	ConfigValidationErr error
}

// Options injects clocks and network/storage hooks for tests.
type Options struct {
	Timeout     time.Duration
	Getenv      func(string) string
	Now         func() time.Time
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	Listen      func(network, addr string) (net.Listener, error)
	Statfs      func(path string) (free, total uint64, err error)
	BrokerTime  func(ctx context.Context, cfg *config.Config, brokers []string) (time.Time, error)
}

type runner struct {
	in   Input
	cfg  *config.Config
	opts Options
}

func newRunner(in Input, opts Options) *runner {
	if in.Config == nil {
		in.Config = config.DefaultConfig()
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 3 * time.Second
	}
	if opts.Getenv == nil {
		opts.Getenv = os.Getenv
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.DialContext == nil {
		d := &net.Dialer{Timeout: opts.Timeout}
		opts.DialContext = d.DialContext
	}
	if opts.Listen == nil {
		opts.Listen = net.Listen
	}
	if opts.Statfs == nil {
		opts.Statfs = statfsFree
	}
	return &runner{in: in, cfg: in.Config, opts: opts}
}

// Run executes every diagnostic check in stable order.
func Run(ctx context.Context, in Input, opts Options) Report {
	r := newRunner(in, opts)
	results := []Result{
		r.checkConfig(),
		r.checkSecrets(),
		r.checkBrokerTCP(ctx),
		r.checkHandshake(ctx),
		r.checkTLS(ctx),
		r.checkSASL(ctx),
		r.checkStorage(ctx),
		r.checkDisk(),
		r.checkClock(ctx),
		r.checkAlertChannels(),
		r.checkPrometheusBind(),
	}
	secrets := r.secretValues()
	for i := range results {
		sanitizeResult(&results[i], secrets)
	}
	return NewReport(results)
}

// NewReport summarizes a result list into verdict and exit code.
func NewReport(checks []Result) Report {
	verdict := Pass
	exit := 0
	for _, r := range checks {
		if r.Status == Fail {
			verdict = Fail
			exit = 1
			break
		}
		if r.Status == Warn && verdict == Pass {
			verdict = Warn
		}
	}
	return Report{Checks: checks, Verdict: verdict, ExitCode: exit}
}

// FormatText writes the human-readable report.
func FormatText(w io.Writer, report Report) {
	tw := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	for _, r := range report.Checks {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", r.Name, r.Status, r.Message)
	}
	tw.Flush()
	for _, r := range report.Checks {
		if r.Remediation == "" && r.Docs == "" {
			continue
		}
		fmt.Fprintf(w, "  %s remediation: %s\n", r.Name, r.Remediation)
		fmt.Fprintf(w, "  %s docs: %s\n", r.Name, r.Docs)
	}
	fmt.Fprintf(w, "verdict: %s (exit %d)\n", report.Verdict, report.ExitCode)
}

// FormatJSON writes the stable machine-readable report.
func FormatJSON(w io.Writer, report Report) error {
	return json.NewEncoder(w).Encode(report)
}

func (r *runner) secretValues() []string {
	seen := make(map[string]bool)
	add := func(v string) {
		if len(v) >= 4 {
			seen[v] = true
		}
	}
	cfg := r.cfg
	if cfg.Kafka.SASL.PasswordEnv != "" {
		add(r.opts.Getenv(cfg.Kafka.SASL.PasswordEnv))
	}
	for _, rule := range cfg.Alerts {
		for _, ch := range rule.Notify {
			add(ch.Webhook)
			if ch.WebhookEnv != "" {
				add(r.opts.Getenv(ch.WebhookEnv))
			}
			if looksEnvName(ch.Webhook) {
				add(r.opts.Getenv(ch.Webhook))
			}
		}
	}
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(k, "STREAMPULSE_") {
			continue
		}
		upper := strings.ToUpper(k)
		if strings.Contains(upper, "PASSWORD") || strings.Contains(upper, "SECRET") || strings.Contains(upper, "TOKEN") {
			add(v)
		}
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

func sanitizeResult(r *Result, secrets []string) {
	for _, s := range secrets {
		r.Message = strings.ReplaceAll(r.Message, s, "[REDACTED]")
		r.Remediation = strings.ReplaceAll(r.Remediation, s, "[REDACTED]")
		r.Docs = strings.ReplaceAll(r.Docs, s, "[REDACTED]")
	}
}

func fail(name, message, remediation, docs string) Result {
	return Result{
		Name:        name,
		Status:      Fail,
		Message:     message,
		Remediation: remediation,
		Docs:        docs,
	}
}

func warn(name, message, remediation, docs string) Result {
	return Result{
		Name:        name,
		Status:      Warn,
		Message:     message,
		Remediation: remediation,
		Docs:        docs,
	}
}

func pass(name, message string) Result {
	return Result{Name: name, Status: Pass, Message: message}
}
