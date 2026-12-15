// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package cli

import (
	"bytes"
	"testing"
	"time"

	"github.com/pulsedev/streampulse/internal/inventory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInventoryCommandsRegistered(t *testing.T) {
	root := NewRootCommand("test")
	for _, name := range []string{"topics", "brokers"} {
		cmd, _, err := root.Find([]string{name})
		require.NoError(t, err)
		assert.Equal(t, name, cmd.Name())
		assert.NotNil(t, cmd.Flags().Lookup("json"))
	}
}

func TestPrintTopicsTable(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	var buf bytes.Buffer
	printTopicsTable(&buf, []inventory.TopicDetail{{
		Name: "orders", Partitions: 6, ReplicationFactor: 3, ISRShrinkCount: 1,
		MessageCount: 100, SizeBytes: 10000, RetentionMS: 604800000,
		RetentionBytes: -1, CleanupPolicy: "delete", MinInsyncReplicas: 2,
		SampleTime: now,
	}})
	out := buf.String()
	for _, want := range []string{
		"TOPIC", "PARTITIONS", "RF", "ISR SHRINK", "RETENTION.MS",
		"cleanup", "orders", "604800000", "12:00:00",
	} {
		if want == "cleanup" {
			assert.Contains(t, out, "delete")
			continue
		}
		assert.Contains(t, out, want)
	}
}

func TestPrintBrokersTable(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	free := int64(1234)
	var buf bytes.Buffer
	printBrokersTable(&buf, []inventory.BrokerDetail{
		{ID: 1, Host: "kafka", Port: 9092, Rack: "r1", Controller: true,
			LeaderPartitions: 4, ReplicaPartitions: 8, DiskFreeBytes: &free, SampleTime: now},
		{ID: 2, Host: "kafka2", Port: 9093, SampleTime: now},
	})
	out := buf.String()
	assert.Contains(t, out, "CONTROLLER")
	assert.Contains(t, out, "DISK FREE")
	assert.Contains(t, out, "1234")
	assert.Contains(t, out, "yes")
	assert.Contains(t, out, "no")
	assert.Contains(t, out, "12:00:00")
}
