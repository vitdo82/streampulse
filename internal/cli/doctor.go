// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package cli

import (
	"os"
	"time"

	"github.com/pulsedev/streampulse/internal/config"
	"github.com/pulsedev/streampulse/internal/doctor"
	"github.com/spf13/cobra"
)

// doctorExit is a test seam for the exit code returned after reporting FAILs.
var doctorExit = os.Exit

func newDoctorCommand() *cobra.Command {
	var (
		jsonOut bool
		timeout time.Duration
	)
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Preflight diagnostics for config, connectivity, storage, and alerting",
		Long: `Run preflight diagnostics and report PASS/FAIL/WARN for each stage:
config, secrets, broker TCP, Kafka handshake, TLS, SASL, storage,
disk headroom, clock skew, alert channels (dry run), and Prometheus bind.

Exits non-zero when any check reports FAIL. --json emits a stable report.`,
		// Doctor must run even when normal config loading would fail, so it
		// shadows the root pre-run and loads config via config.Inspect.
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			in := config.Inspect(cmd.Flags())
			report := doctor.Run(cmd.Context(), doctor.Input{
				Config:              in.Config,
				Path:                in.Path,
				UnknownKeys:         in.UnknownKeys,
				ConfigParseErr:      in.ParseErr,
				ConfigValidationErr: in.ValidationErr,
			}, doctor.Options{Timeout: timeout})
			if jsonOut {
				if err := doctor.FormatJSON(cmd.OutOrStdout(), report); err != nil {
					return err
				}
			} else {
				doctor.FormatText(cmd.OutOrStdout(), report)
			}
			if report.ExitCode != 0 {
				doctorExit(report.ExitCode)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output the diagnostic report as JSON")
	cmd.Flags().DurationVar(&timeout, "timeout", 3*time.Second, "Per-check network timeout")
	return cmd
}
