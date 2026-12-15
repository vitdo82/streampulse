// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/pulsedev/streampulse/internal/inventory"
	"github.com/spf13/cobra"
)

func newTopicsCommand() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "topics",
		Short: "List topic inventory detail",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := CfgFromContext(cmd.Context())
			if err != nil {
				return err
			}
			client, err := newKafkaClient(cfg)
			if err != nil {
				return err
			}
			defer client.Close()

			now := time.Now().UTC()
			details, err := inventory.TopicDetails(cmd.Context(), client, now)
			if err != nil {
				return err
			}
			interval, err := cfg.ParseScrapeInterval()
			if err != nil {
				interval = 5 * time.Second
			}
			inventory.StaleTopics(details, time.Now().UTC(), interval)

			if jsonOut {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(details)
			}
			printTopicsTable(cmd.OutOrStdout(), details)
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func newBrokersCommand() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "brokers",
		Short: "List broker inventory detail",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := CfgFromContext(cmd.Context())
			if err != nil {
				return err
			}
			client, err := newKafkaClient(cfg)
			if err != nil {
				return err
			}
			defer client.Close()

			now := time.Now().UTC()
			details, err := inventory.BrokerDetails(cmd.Context(), client, now)
			if err != nil {
				return err
			}
			interval, err := cfg.ParseScrapeInterval()
			if err != nil {
				interval = 5 * time.Second
			}
			inventory.StaleBrokers(details, time.Now().UTC(), interval)

			if jsonOut {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(details)
			}
			printBrokersTable(cmd.OutOrStdout(), details)
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func printTopicsTable(w io.Writer, details []inventory.TopicDetail) {
	tw := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "TOPIC\tPARTITIONS\tRF\tISR SHRINK\tMESSAGES\tSIZE\tRETENTION.MS\tRETENTION.BYTES\tCLEANUP.POLICY\tMIN.ISR\tSAMPLE")
	for _, d := range details {
		sample := d.SampleTime.UTC().Format("15:04:05")
		if d.Stale {
			sample += " STALE"
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%d\t%s\n",
			d.Name, d.Partitions, d.ReplicationFactor, d.ISRShrinkCount,
			d.MessageCount, d.SizeBytes, d.RetentionMS, d.RetentionBytes,
			d.CleanupPolicy, d.MinInsyncReplicas, sample)
	}
	tw.Flush()
}

func printBrokersTable(w io.Writer, details []inventory.BrokerDetail) {
	tw := tabwriter.NewWriter(w, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tHOST\tPORT\tRACK\tCONTROLLER\tLEADERS\tREPLICAS\tDISK FREE\tSAMPLE")
	for _, d := range details {
		diskFree := "-"
		if d.DiskFreeBytes != nil {
			diskFree = fmt.Sprintf("%d", *d.DiskFreeBytes)
		}
		sample := d.SampleTime.UTC().Format("15:04:05")
		if d.Stale {
			sample += " STALE"
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%s\t%s\t%d\t%d\t%s\t%s\n",
			d.ID, d.Host, d.Port, d.Rack, boolLabel(d.Controller),
			d.LeaderPartitions, d.ReplicaPartitions, diskFree, sample)
	}
	tw.Flush()
}

func boolLabel(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}
